from __future__ import annotations

import threading
import logging
from contextlib import nullcontext
from uuid import uuid4
import time
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from typing import Any

from core.drive.auth_service import load_creds
from core.drive.index_runtime import maybe_flush_indexes
from core.drive.logging_utils import setup_logging
from core.drive.schema import IndexFile
from core.drive.text_extraction_csv import write_text_extraction_rows
from core.errors import CredentialsError

from core.documents.ocr import check_ocr
from core.documents.ocr_options import log_runtime_budget
from core.documents.ocr_profile_io import publish_profile_summary
from core.documents.progress import completed_with_progress
from core.documents.scheduling import document_results
from core.documents.task_runtime import task_document_results
from core.pipeline.progress import has_stage_monitor
from core.pipeline.task_store import run_lease

from .options import ExtractDocumentsFromIndexOptions
from .service import apply_extraction_result, finalize_extraction_run, prepare_extraction_run

logger = logging.getLogger(__name__)


def _flush_progress(
    *,
    processed: int,
    flush_every: int,
    log_every: int,
    start_ts: float,
    included_index,
    excluded_index,
    included_map: dict[str, IndexFile],
    excluded_map: dict[str, IndexFile],
    included_path: str,
    excluded_path: str,
    logger,
) -> None:
    maybe_flush_indexes(
        processed=processed,
        flush_every=flush_every,
        log_every=None if has_stage_monitor() else log_every,
        start_ts=start_ts,
        included_index=included_index,
        excluded_index=excluded_index,
        included_map=included_map,
        excluded_map=excluded_map,
        included_path=included_path,
        excluded_path=excluded_path,
        logger=logger,
    )


def _record_result(
    *,
    result: dict[str, Any],
    processed: int,
    stats: dict[str, Any],
    items: list[dict[str, Any]],
    state: dict[str, Any],
    start_ts: float,
    logger,
) -> int:
    processed += 1
    stats["processed"] = processed
    apply_extraction_result(
        result,
        stats=stats,
        items=items,
        included_map=state["included_map"],
        excluded_map=state["excluded_map"],
        text_rows_by_file_id=state["text_rows_by_file_id"],
        preserve_existing_on_failure=state.get("preserve_existing_on_failure", False),
        output_dir=state["output_dir"],
    )
    if result.get("status") != "success":
        # Publish exclusion before the next checkpoint of the indexes.
        write_text_extraction_rows(state["output_dir"], state["text_rows_by_file_id"])
    if result.get("status") != "success" and stats["failed"] == 1:
        logger.warning("Document extraction failed, see the extraction report for details")
    _flush_progress(
        processed=processed,
        flush_every=state["flush_every"],
        log_every=state["log_every"],
        start_ts=start_ts,
        included_index=state["included_index"],
        excluded_index=state["excluded_index"],
        included_map=state["included_map"],
        excluded_map=state["excluded_map"],
        included_path=state["included_path"],
        excluded_path=state["excluded_path"],
        logger=logger,
    )
    return processed


def _cancel_pending_futures(futures) -> int:
    cancelled = 0
    for future in list(futures):
        cancel = getattr(future, "cancel", None)
        if callable(cancel) and cancel():
            cancelled += 1
    return cancelled


def _drain_extract_futures(
    *,
    extract_futures: dict,
    processed: int,
    stats: dict[str, Any],
    items: list[dict[str, Any]],
    state: dict[str, Any],
    start_ts: float,
    logger,
    cancel_pending: bool = False,
) -> tuple[int, int]:
    cancelled = 0
    if cancel_pending:
        for future in list(extract_futures):
            cancel = getattr(future, "cancel", None)
            if callable(cancel) and cancel():
                extract_futures.pop(future, None)
                cancelled += 1

    for done in completed_with_progress(list(extract_futures), stage="extraction"):
        doc_info = extract_futures.pop(done, {})
        try:
            result = done.result()
        except Exception as exc:
            result = {
                "status": "failed",
                "stage": "extract",
                "reason": f"{type(exc).__name__}: {exc}",
                "doc": doc_info,
            }
        processed = _record_result(
            result=result,
            processed=processed,
            stats=stats,
            items=items,
            state=state,
            start_ts=start_ts,
            logger=logger,
        )
    return processed, cancelled


def _run_extraction(
    options: ExtractDocumentsFromIndexOptions,
    *,
    creds=None,
    collected=None,
    auto_load_creds: bool = True,
    configure_logging: bool = True,
    return_report: bool = False,
    monitor=None,
) -> int | dict:
    if configure_logging:
        setup_logging(options.verbose)
    logger.info("Starting document extraction pipeline at out=%s", options.out)

    if monitor is not None:
        monitor.phase_changed("pianificazione")
    state = prepare_extraction_run(options)
    stats = state["stats"]
    docs = state["docs"]

    logger.info("Queued %s files for extraction", stats["queued"])
    if not state["skip_excluded"]:
        logger.info("Excluded documents are eligible for retry; force=%s", options.reprocess_excluded)
    if state["skip_included"]:
        logger.info("Skip-included enabled")
    logger.info(
        "Workers: download=%s, extract=%s, max_in_flight=%s",
        state["download_workers"],
        state["extract_workers"],
        state["max_in_flight"],
    )

    items: list[dict[str, Any]] = []
    t0 = time.time()
    processed = 0
    stop_event = threading.Event()
    resources = None
    if options.profile_ocr:
        from core.documents.ocr_metrics import ResourceSampler
        state["profile_directory"] = Path(options.out) / "ocr_profiles" / uuid4().hex
        state["profile_directory"].mkdir(parents=True, exist_ok=False)
        logger.info("OCR profiling enabled for newly executed pages | output=%s", state["profile_directory"])

    if monitor is not None:
        for key in set(options.file_ids).difference(doc["file_id"] for doc in docs):
            monitor.document(key, "skipped")
        monitor.slots(io=0, cpu=0)
        with monitor.lock:
            monitor.limits = dict(io=state["download_workers"],
                                  cpu=min(state["extract_workers"], state["max_in_flight"]))
    if docs:
        if options.ocr.enabled:
            log_runtime_budget(options.ocr,state['extract_workers'])
            check_ocr(options.ocr)
            if collected is not None and options.ocr.engine == 'rapidocr':
                from core.documents.offline_sources import require_local_models
                require_local_models()
        from core.documents.retained_sources import retained_digest
        needs_drive = collected is None and any(not doc.get("local") and not retained_digest(doc) for doc in docs)
        if needs_drive:
            if creds is None:
                if not auto_load_creds:
                    raise CredentialsError(
                        "Drive credentials are required for document extraction. "
                        "Pass explicit credentials or enable environment-based loading."
                    )
                if monitor is not None:
                    monitor.phase_changed("autenticazione", wait="rete")
                logger.info("Loading credentials...")
                creds = load_creds()
                logger.info("Credentials loaded")
        else:
            logger.info("No remote documents queued; skipping credential load")
            creds = None

        if options.task_engine:
            if monitor is not None:
                monitor.phase_changed("estrazione")
            with ResourceSampler() if options.profile_ocr else nullcontext() as sampler:
                for result in task_document_results(
                    docs, options=options, state=state, creds=creds, stop_event=stop_event, monitor=monitor, collected=collected,
                ):
                    processed = _record_result(
                        result=result, processed=processed, stats=stats, items=items,
                        state=state, start_ts=t0, logger=logger,
                    )
            if sampler is not None:
                resources = sampler.summary()
            if stats["interrupted"]:
                stats["not_processed_due_to_interrupt"] = stats["queued"] - processed
        else:
            extract_futures: dict = {}
            with (
                ThreadPoolExecutor(max_workers=state["download_workers"]) as download_pool,
                ProcessPoolExecutor(
                    max_workers=state["extract_workers"],
                    initializer=setup_logging,
                    initargs=(options.verbose,),
                ) as extract_pool,
            ):
                download_futures: dict = {}
                try:
                    for result in document_results(
                        docs,
                        download_pool=download_pool,
                        extract_pool=extract_pool,
                        download_futures=download_futures,
                        extract_futures=extract_futures,
                        download_workers=state["download_workers"],
                        max_in_flight=state["max_in_flight"],
                        creds=creds,
                        stop_event=stop_event,
                        options=options,
                    ):
                        processed = _record_result(
                            result=result,
                            processed=processed,
                            stats=stats,
                            items=items,
                            state=state,
                            start_ts=t0,
                            logger=logger,
                        )
                except KeyboardInterrupt:
                    stop_event.set()
                    stats["interrupted"] = 1
                    stats["cancelled_downloads"] += _cancel_pending_futures(download_futures)
                    processed, cancelled_extracts = _drain_extract_futures(
                        extract_futures=extract_futures,
                        processed=processed,
                        stats=stats,
                        items=items,
                        state=state,
                        start_ts=t0,
                        logger=logger,
                        cancel_pending=True,
                    )
                    stats["cancelled_extracts"] += cancelled_extracts
                    stats["not_processed_due_to_interrupt"] = max(
                        0,
                        int(stats.get("queued") or 0) - int(stats.get("processed") or 0),
                    )
                    state["runtime_issues"].append(
                        {
                            "code": "interrupt",
                            "message": (
                                "Interrupted by user; drained submitted extraction tasks "
                                "and cancelled pending work before finalization."
                            ),
                        }
                    )
                    logger.warning(
                        "Interrupted by user, drained in-flight extraction tasks and flushing indexes..."
                    )
    if options.profile_ocr:
        try:
            state["profile_report"] = publish_profile_summary(
                state["profile_directory"], stats=stats, wall_seconds=time.time()-t0, resources=resources,
                expected_ranges=stats.get("extract_page_ranges_executed", 0), provenance=state["provenance"],
            )
        except OSError:
            logger.warning("OCR profile summary could not be published | output=%s", state["profile_directory"])
    if monitor is not None:
        monitor.phase_changed("pubblicazione indici")
    logger.info("Saving extraction indexes, manifests and report...")
    report = finalize_extraction_run(
        options=options,
        state=state,
        items=items,
        start_ts=t0,
    )
    if monitor is None:
        logger.info("Report saved to %s", state["report_path"])
        logger.info("Extraction %s | queued=%s succeeded=%s failed=%s skipped=%s reused documents=%s pages=%s new pages=%s new OCR=%s | %.1fs | report=%s",
                    report["status"], stats["queued"], stats["succeeded"], stats["failed"],
                    stats["skipped_included"], stats.get("documents_reused", 0),
                    stats.get("pages_reused", 0), stats.get("pages_executed", 0),
                    stats.get("ocr_pages_executed", 0), time.time() - t0, state["report_path"])
    if return_report:
        return report
    return 2 if report["status"] in {"warning", "interrupted"} else 0


def run_extraction(
    options: ExtractDocumentsFromIndexOptions, *, creds=None, auto_load_creds: bool = True,
    configure_logging: bool = True, return_report: bool = False, collected=None, monitor=None,
) -> int | dict:
    if collected is not None and not options.task_engine:
        raise ValueError("Offline extraction requires the persistent task engine")
    kwargs = {"creds": creds, "auto_load_creds": auto_load_creds, "collected": collected,
              "configure_logging": configure_logging, "return_report": return_report, "monitor": monitor}
    if options.task_engine:
        # Hold the lease across planning AND publication, including zero-task runs.
        with run_lease(Path(options.out) / ".tasks/coordinator.lock"):
            return _run_extraction(options, **kwargs)
    return _run_extraction(options, **kwargs)


__all__ = [
    "_cancel_pending_futures",
    "_drain_extract_futures",
    "_flush_progress",
    "_record_result",
    "run_extraction",
]
