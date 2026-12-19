"""Document-specific DAG expansion over a shared, bounded CPU/IO executor."""

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
import logging
from uuid import uuid4

from core.documents.acquisition import DiskAcquisition
from core.documents.task_workers import inspect_pdf, extract_range, assemble_document
from core.documents.versioning import document_signature, previous_page_directory
from core.drive.logging_utils import setup_logging
from core.pipeline.completion import completed_with_progress
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_graph import Task, TaskGraph, TERMINAL
from core.pipeline.task_store import TaskStore

logger = logging.getLogger(__name__)


def _expand(graph, job, options, root, signature, force):
    """Add only work whose document structure is now known; never create nested pools."""
    doc, keys = job["doc"], job["keys"]
    acquired = graph.results[job["acquire"]]
    source_hash = acquired["sha256"]
    base = [doc["file_id"], source_hash, signature, force]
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
    batch = options.page_batch_size if count >= options.page_parallel_threshold else count
    ranges, tasks = [], []
    previous_pages = previous_page_directory(doc, options.out, source_hash) if not force else None
    for first in range(1, count + 1, batch):
        last = min(count, first + batch - 1)
        key = fingerprint([base, "pages", first, last])
        ranges.append((key, first, last))
        tasks.append(Task(
            key, "extract_pages", extract_range,
            (acquired["path"], first, last, str(root / "pages" / fingerprint(base)), options.ocr,
             options.min_normal_score, options.min_score_delta, previous_pages),
            dependencies=(job["inspect"],), identity=[base, first, last],
            group=doc["file_id"],
        ))
    key = fingerprint([base, "assemble", document_signature(doc), batch])
    tasks.append(Task(
        key, "assemble", assemble_document,
        (doc, options, ranges, source_hash, signature, acquired.get("source_revision"),
         document_signature(doc), str(root / "pages" / fingerprint(base))),
        dependencies=tuple(item[0] for item in ranges),
        identity=[base, document_signature(doc), acquired.get("source_revision")],
        allow_failed_dependencies=True, with_dependencies=True,
        group=doc["file_id"],
    ))
    graph.add(tasks)
    keys.extend(task.key for task in tasks)
    job["assemble"] = key


def task_document_results(docs, *, options, state, creds, stop_event):
    root = Path(options.out) / ".tasks"
    force = uuid4().hex if options.reprocess_included or options.reprocess_excluded else None
    active = {}
    remaining = iter(docs)
    exhausted = False
    # Keep a bounded buffer of documents beyond the download slots so completed
    # acquisitions do not starve the independent CPU pool.
    cpu_limit = min(state["extract_workers"], state["max_in_flight"])
    active_limit = state["download_workers"] + cpu_limit
    logger.info("Document scheduling: active=%s, download=%s, CPU=%s",
                active_limit, state["download_workers"], cpu_limit)
    store = TaskStore(root / "tasks.sqlite")
    try:
        with (ThreadPoolExecutor(max_workers=state["download_workers"]) as io_pool,
              ProcessPoolExecutor(max_workers=state["extract_workers"],
                                  initializer=setup_logging,
                                  initargs=(options.verbose,)) as cpu_pool):
            graph = TaskGraph(store, {"io": io_pool, "cpu": cpu_pool},
                              {"io": state["download_workers"],
                               "cpu": cpu_limit})
            acquisition = DiskAcquisition(root / "sources", creds, stop_event,
                                          out=options.out, signature=state["signature"],
                                          force=bool(force))
            try:
                while True:
                    while not exhausted and len(active) < active_limit:
                        doc = next(remaining, None)
                        if doc is None:
                            exhausted = True
                            break
                        key = fingerprint(["acquire", doc["file_id"]])
                        graph.add([Task(key, "acquire", acquisition.acquire, (doc,),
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
                            _expand(graph, job, options, root, state["signature"], force)
                            terminal = job.get("assemble", job["inspect"])
                            if graph.states.get(terminal) not in TERMINAL:
                                continue
                            if "assemble" not in job and graph.states[terminal] == "completed":
                                continue
                            output = graph.results[terminal]
                        else:
                            output = result
                        if output.get("status") != "success":
                            output = {"status": "failed", "doc": job["doc"],
                                      "stage": "download" if terminal == acquire_key else "extract",
                                      "reason": output.get("error") or "task_failed"}
                        elif not output.get('page_errors') and job['doc'].get('local'):
                            acquisition.release(job['doc'])
                        # Retain verified remote PDF snapshots for incremental extraction.
                        del active[key]
                        graph.forget(job["keys"])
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
                graph.interrupt()
                state["runtime_issues"].append({"code": "interrupt",
                    "message": "Stopped task dispatch; running page checkpoints were preserved."})
                # Assemblies already running may have published a complete document.
                for job in active.values():
                    key = job.get("assemble")
                    if key and graph.results.get(key, {}).get("status") == "success":
                        yield graph.results[key]
            finally:
                # Stop and drain IO before removing shared archive snapshots.
                io_pool.shutdown(wait=True, cancel_futures=True)
                acquisition.clean_remote()
                state["stats"].update(graph.metrics)
    finally:
        store.close()
