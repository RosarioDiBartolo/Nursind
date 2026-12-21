"""Document-specific DAG expansion over a shared, bounded CPU/IO executor."""

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from multiprocessing import get_context
from pathlib import Path
import logging
from uuid import uuid4

from core.documents.acquisition import DiskAcquisition
from core.documents.ocr_profile_io import profiled_extract_range
from core.documents.task_workers import inspect_pdf, extract_range, assemble_document, read_page_checkpoint, reusable_page
from core.documents.versioning import document_signature, compatible_document
from core.documents.checkpoint_history import checkpoint_bases, known_legacy_signatures, legacy_journal_directories, page_namespace
from core.drive.logging_utils import setup_logging
from core.pipeline.completion import completed_with_progress
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_graph import Task, TaskGraph, TERMINAL
from core.pipeline.task_store import TaskStore
from core.pipeline.task_signals import init_process_signals

logger = logging.getLogger(__name__)


def _expand(graph, job, options, root, signature, provenance, bases, signatures, legacy_directories, profile_directory=None):
    """Add only work whose document structure is now known; never create nested pools."""
    doc, keys = job["doc"], job["keys"]
    acquired = graph.results[job["acquire"]]
    source_hash = acquired["sha256"]
    base, previous_pages, selected = page_namespace(root, doc, source_hash, doc.get("_force"), bases, signatures, legacy_directories)
    if "inspect" not in job:
        key = fingerprint([base, "inspect"])
        graph.add([Task(key, "inspect", inspect_pdf,
                        (acquired["path"], str(root / "inspect" / f"{key}.json")),
                        dependencies=(job["acquire"],), identity=base, group=doc["file_id"])])
        job["inspect"] = key
        keys.append(key)
        return
    if graph.states.get(job["inspect"]) != "completed" or "assemble" in job:
        return
    count = graph.results[job["inspect"]]["page_count"]
    if selected and max(selected) > count:
        job["selection_error"] = f"Selected page exceeds source page count ({count})"
        return
    if doc.get("_force") and selected and compatible_document(
        options.out, doc.get("existing_doc_json"), doc, source_sha256=source_hash,
        indexed=doc.get("_indexed", False),
    ):
        # A complete historical document is not a license to OCR healthy,
        # unselected pages. Without their checkpoints a selective refresh is
        # not reconstructible without changing its scope.
        missing = 0
        for number in range(1, count + 1):
            if number not in selected and not any(
                reusable_page(read_page_checkpoint(Path(folder) / f"page-{number}.json"), number)
                for folder, _ in previous_pages
            ):
                missing += 1
        if missing:
            job["selection_error"] = f"Page refresh requires {missing} missing unselected checkpoints; select the whole document explicitly"
            return
    batch = options.page_batch_size if count >= options.page_parallel_threshold else count
    ranges, tasks = [], []
    for first in range(1, count + 1, batch):
        last = min(count, first + batch - 1)
        key = fingerprint([base, "pages", first, last])
        ranges.append((key, first, last))
        args = (acquired["path"], first, last, str(root / "pages" / fingerprint(base)), options.ocr,
                options.min_normal_score, options.min_score_delta, previous_pages, provenance, selected)
        function = extract_range
        if profile_directory:
            function = profiled_extract_range
            args = (str(Path(profile_directory) / f"range-{key}.json"), doc["file_id"], *args)
        tasks.append(Task(
            key, "extract_pages", function, args,
            dependencies=(job["inspect"],), identity=[base, first, last],
            group=doc["file_id"],
        ))
    key = fingerprint([base, "assemble", document_signature(doc), batch])
    tasks.append(Task(
        key, "assemble", assemble_document,
        (doc, options, ranges, source_hash, signature, acquired.get("source_revision"),
         document_signature(doc), str(root / "pages" / fingerprint(base)), provenance),
        dependencies=tuple(item[0] for item in ranges),
        identity=[base, document_signature(doc), acquired.get("source_revision")],
        allow_failed_dependencies=True, with_dependencies=True,
        group=doc["file_id"],
    ))
    graph.add(tasks)
    keys.extend(task.key for task in tasks)
    job["assemble"] = key


def task_document_results(docs, *, options, state, creds, stop_event, monitor=None, collected=None):
    root = Path(options.out) / ".tasks"
    # Keep a bounded buffer of documents beyond the download slots so completed
    # acquisitions do not starve the independent CPU pool.
    cpu_limit = min(state["extract_workers"], state["max_in_flight"])
    active_limit = state["download_workers"] + cpu_limit
    logger.info("Document scheduling: active=%s, download=%s, CPU=%s",
                active_limit, state["download_workers"], cpu_limit)
    store = TaskStore(root / "tasks.sqlite")
    try:
        # run_extraction holds this output's lease across planning/publication.
        logger.info("Legacy extraction journal: interrupted tasks recovered=%s",
                    store.recover_interrupted())
        bases = checkpoint_bases(store)
        signatures = known_legacy_signatures(options.out)
        legacy_directories = legacy_journal_directories(store, root, docs)
        logger.info("Checkpoint history: %d source scopes, %d legacy signatures", len(bases), len(signatures))
        yield from _run_graph(docs, options, state, creds, stop_event, monitor, collected, store, root,
                              cpu_limit, active_limit, bases, signatures, legacy_directories)
    finally:
        store.close()


def _run_graph(docs, options, state, creds, stop_event, monitor, collected, store, root,
               cpu_limit, active_limit, bases, signatures, legacy_directories):
    active = {}
    remaining = iter(docs)
    exhausted = False
    initializer, initargs = setup_logging, (options.verbose,)
    events = None
    if monitor is not None:
        events = get_context("spawn").Queue()
        monitor.events = events
        initializer, initargs = init_process_signals, (events, setup_logging, options.verbose)
    try:
        with (ThreadPoolExecutor(max_workers=state["download_workers"]) as io_pool,
              ProcessPoolExecutor(max_workers=state["extract_workers"],
                                  initializer=initializer, initargs=initargs) as cpu_pool):
            graph = TaskGraph(store, {"io": io_pool, "cpu": cpu_pool},
                              {"io": state["download_workers"],
                               "cpu": cpu_limit}, monitor=monitor)
            acquisition = DiskAcquisition(root / "sources", creds, stop_event,
                                          out=options.out, signature=state["signature"])
            try:
                while True:
                    while not exhausted and len(active) < active_limit:
                        doc = next(remaining, None)
                        if doc is None:
                            exhausted = True
                            break
                        if doc.get("_force"):
                            doc["_force"] = uuid4().hex
                        key = fingerprint(["acquire", doc["file_id"]])
                        args = (doc,) if collected is None else (doc, collected[doc["file_id"]])
                        graph.add([Task(key, "acquire", acquisition.acquire, args,
                                        resource="io", cacheable=False,
                                        group=doc["file_id"],
                                        identity=document_signature(doc))])
                        active[key] = {"doc": doc, "acquire": key, "keys": [key]}
                    for key, job in list(active.items()):
                        acquire_key = job["acquire"]
                        if graph.states.get(acquire_key) not in TERMINAL:
                            continue
                        result = graph.results[acquire_key]
                        terminal = acquire_key
                        if "canonical_result" in result:
                            output = result["canonical_result"]
                            graph.metrics["documents_reused"] = graph.metrics.get(
                                "documents_reused", 0) + 1
                        elif graph.states[acquire_key] == "completed":
                            _expand(graph, job, options, root, state["signature"], state["provenance"], bases, signatures, legacy_directories, state.get("profile_directory"))
                            terminal = job.get("assemble", job["inspect"])
                            if job.get("selection_error"):
                                output = {"status": "failed", "error": job["selection_error"]}
                            elif graph.states.get(terminal) not in TERMINAL:
                                continue
                            elif "assemble" not in job and graph.states[terminal] == "completed":
                                continue
                            else:
                                output = graph.results[terminal]
                        else:
                            output = result
                        if output.get("status") != "success":
                            output = {"status": "failed", "doc": job["doc"],
                                      "stage": "selection" if job.get("selection_error") else ("download" if terminal == acquire_key else "extract"),
                                      "reason": output.get("error") or "task_failed"}
                        elif collected is None and not output.get('page_errors') and job['doc'].get('local'):
                            acquisition.release(job['doc'])
                        # Retain verified remote PDF snapshots for incremental extraction.
                        del active[key]
                        graph.forget(job["keys"])
                        if monitor is not None:
                            monitor.update(pages={"reused": result.get("reused_page_count", 0)})
                            outcome = ("failed" if output.get("status") != "success" else
                                       "partial" if output.get("page_errors") else
                                       "reused" if "canonical_result" in result or output.get("reused_document") else "new")
                            monitor.document(job["doc"]["file_id"], outcome)
                        yield output
                    if not active and exhausted:
                        break
                    changed = graph.submit_ready()
                    if graph.futures:
                        future = next(completed_with_progress(graph.futures, stage="document tasks"))
                        graph.collect(future)
                        del future
                    elif not changed and active:
                        raise RuntimeError("Document task graph cannot make progress")
            except KeyboardInterrupt:
                stop_event.set()
                state["stats"]["interrupted"] = 1
                if monitor is not None:
                    monitor.phase_changed("annullamento", wait="worker")
                graph.interrupt()
                state["runtime_issues"].append({"code": "interrupt",
                    "message": "Stopped task dispatch; running page checkpoints were preserved."})
                # Assemblies already running may have published a complete document.
                for job in active.values():
                    key = job.get("assemble")
                    if key and graph.results.get(key, {}).get("status") == "success":
                        output = graph.results[key]
                        if monitor is not None:
                            monitor.document(job["doc"]["file_id"], "partial" if output.get("page_errors") else "new")
                        yield output
            finally:
                # Stop and drain IO before removing shared archive snapshots.
                io_pool.shutdown(wait=True, cancel_futures=True)
                acquisition.clean_remote()
                state["stats"].update(graph.metrics)
    finally:
        if monitor is not None:
            with monitor.lock:
                try:
                    # All executors have stopped. Flush the parent process's
                    # asynchronous feeder before closing its queue.
                    events.put(None)
                    monitor.drain(until_sentinel=True)
                finally:
                    monitor.events = None
                    monitor.slots(tasks=set(), io=0, cpu=0)
                    events.close()
