from __future__ import annotations

import os
import logging
from dataclasses import asdict
from pathlib import Path
import threading
import time
from typing import Any, Iterable

from core.drive.fs_utils import ensure_dir
from core.drive.index import MapIndex
from core.drive.index_runtime import resolve_output_path, update_index_meta
from core.drive.io_json import write_json
from core.drive.schema import IndexFile, Outputs
from core.drive.text_extraction_csv import (
    build_employee_csv_rel_path,
    build_doc_json_rel_path,
    build_text_extraction_row,
    load_text_extraction_rows,
    prune_stale_text_extraction_docs,
    write_text_extraction_rows,
)
from core.reporting import build_stage_report

from core.documents.ocr_options import OcrOptions

from .options import ExtractDocumentsFromIndexOptions
from .planning import build_initial_stats, collect_docs
from .workers import download_pdf_bytes, extract_and_write
from core.documents.versioning import extraction_signature, reusable_local_rows, preserve_document
from core.documents.checkpoint_history import pending_refreshes

logger = logging.getLogger(__name__)


def _normalize_failure(doc_info: dict[str, Any], exc: Exception, *, stage: str) -> dict[str, Any]:
    return {
        "status": "failed",
        "stage": stage,
        "reason": f"{type(exc).__name__}: {exc}",
        "doc": doc_info,
    }


def _run_one_index_document(
    doc_info: dict[str, Any],
    *,
    creds,
    out_dir: str,
    min_normal_score: float,
    min_score_delta: float,
    ocr: OcrOptions | None = None,
    stop_event: threading.Event | None = None,
) -> dict[str, Any]:
    stop_flag = stop_event or threading.Event()
    download_result = download_pdf_bytes(creds, doc_info, stop_flag)
    if download_result.get("status") != "success":
        return dict(download_result)
    try:
        return extract_and_write(
            download_result["data"],
            doc_info,
            out_dir,
            min_normal_score,
            min_score_delta,
            ocr,
        )
    except Exception as exc:  # pragma: no cover - defensive parity with runtime
        return _normalize_failure(doc_info, exc, stage="extract")


def process_one_index_document(
    doc_info: dict[str, Any],
    *,
    creds,
    out_dir: str,
    min_normal_score: float,
    min_score_delta: float,
    ocr: OcrOptions | None = None,
) -> dict[str, Any]:
    stop_event = threading.Event()
    result = _run_one_index_document(
        doc_info,
        creds=creds,
        out_dir=out_dir,
        min_normal_score=min_normal_score,
        min_score_delta=min_score_delta,
        ocr=ocr,
        stop_event=stop_event,
    )
    if result.get("status") == "success":
        return {
            "status": "ok",
            "error": None,
            "error_code": None,
            "source_file_id": result.get("file_id"),
            "source_file_name": result.get("file_name"),
            "source_employee": result.get("employee"),
            "doc_json": result.get("doc_json"),
            "selected_mode": result.get("selected_mode"),
            "source_text_ref": result.get("source_text_ref"),
        }

    doc = result.get("doc") or {}
    reason = str(result.get("reason") or "processing_failed")
    return {
        "status": "error",
        "error": reason,
        "error_code": str(result.get("stage") or "processing_error"),
        "source_file_id": doc.get("file_id"),
        "source_file_name": doc.get("file_name"),
        "source_employee": doc.get("employee"),
        "doc_json": None,
        "selected_mode": None,
        "source_text_ref": doc.get("source_text_ref"),
    }


def process_many_index_documents(
    docs: Iterable[dict[str, Any]],
    *,
    creds,
    out_dir: str,
    min_normal_score: float,
    min_score_delta: float,
    ocr: OcrOptions | None = None,
) -> dict[str, Any]:
    normalized_docs = list(docs)
    items: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    stats = {
        "files_total": len(normalized_docs),
        "files_processed": 0,
        "files_error": 0,
    }

    for doc_info in normalized_docs:
        result = process_one_index_document(
            doc_info,
            creds=creds,
            out_dir=out_dir,
            min_normal_score=min_normal_score,
            min_score_delta=min_score_delta,
            ocr=ocr,
        )
        items.append(dict(result))
        if result.get("status") == "ok":
            stats["files_processed"] += 1
            continue
        stats["files_error"] += 1
        issues.append(
            {
                "code": str(result.get("error_code") or "processing_error"),
                "source_file_id": str(result.get("source_file_id") or ""),
                "message": str(result.get("error") or "processing_failed"),
            }
        )
    return build_stage_report(
        stage="extract_documents_from_index",
        inputs={
            "output_dir": os.path.abspath(out_dir),
            "min_normal_score": float(min_normal_score),
            "min_score_delta": float(min_score_delta),
        },
        outputs={"output_dir": os.path.abspath(out_dir)},
        stats=stats,
        row_totals={"items": len(items), "issues": len(issues)},
        items=items,
        issues=issues,
    )


def prepare_extraction_run(options: ExtractDocumentsFromIndexOptions) -> dict[str, Any]:
    ensure_dir(options.out)
    index_path = options.index if os.path.isabs(options.index) else os.path.abspath(options.index)
    included_path = resolve_output_path(options.out, options.included)
    excluded_path = resolve_output_path(options.out, options.excluded)
    report_path = resolve_output_path(options.out, options.report)

    from core.drive.scan.inventory import index_for, read_inventory
    artifact_root=Path(options.out).parent
    canonical_index=artifact_root/'scan/included.index.json'
    if options.workspace_inventory or (Path(index_path).resolve()==canonical_index.resolve()
            and read_inventory(artifact_root,strict=False) is not None):
        source = index_for(artifact_root)
    else:
        source = MapIndex.load_index(index_path, strict=True)
    existing_included = MapIndex.load_index(included_path, strict=False)
    existing_excluded = MapIndex.load_index(excluded_path, strict=False)
    included_map: dict[str, IndexFile] = {key: value for key, value in existing_included.files.items() if key in source.files}
    excluded_map: dict[str, IndexFile] = {key: value for key, value in existing_excluded.files.items() if key in source.files}
    text_rows_by_file_id = {
        file_id: row
        for file_id, row in load_text_extraction_rows(options.out).items()
        if file_id in included_map
    }

    skip_included = options.skip_included and not options.reprocess_included
    skip_excluded = not options.reprocess_excluded and not options.task_engine
    download_workers = max(
        1,
        options.download_workers if options.download_workers is not None else options.workers,
    )
    extract_workers = max(1, options.extract_workers)
    max_in_flight = max(1, options.max_in_flight)
    flush_every = max(1, options.flush_every)
    log_every = max(1, options.log_every)

    stats = build_initial_stats(len(source.files))
    signature = extraction_signature(options) if options.task_engine else None
    provenance = {"implementation_signature": signature, "configuration": asdict(options.ocr),
                  "min_normal_score": options.min_normal_score, "min_score_delta": options.min_score_delta}
    reusable_rows = text_rows_by_file_id
    pending = pending_refreshes(options.out) if options.task_engine else {}
    if pending:
        logger.info("Found %s unfinished explicit document refreshes", len(pending))
    if options.task_engine and not options.workspace_inventory:
        reusable_rows = reusable_local_rows(
            text_rows_by_file_id, source.files, options.out, signature,
        )
        reusable_rows = {k: v for k, v in reusable_rows.items() if k not in options.reprocess_pages and k not in pending}
    elif options.workspace_inventory:
        reusable_rows = {}  # Adopt or repair only claimed documents through acquisition.
    selected_files = {} if options.reconcile_only else source.files
    if options.file_ids or options.reprocess_pages:
        requested = set(options.file_ids or options.reprocess_pages)
        if set(options.reprocess_pages) - requested:
            raise ValueError("reprocess_pages must be within file_ids")
        unknown = requested - source.files.keys()
        if unknown:
            raise ValueError(f"Unknown source file IDs: {', '.join(sorted(unknown))}")
        selected_files = {key: value for key, value in source.files.items()
                          if key in requested}
    docs = collect_docs(
        selected_files,
        included_map,
        excluded_map,
        existing_text_rows=reusable_rows,
        skip_included=skip_included,
        skip_excluded=skip_excluded,
        limit=options.limit,
        stats=stats,
    )
    included_index = MapIndex.generate_index(source.root_id, source.employee_count, included_map)
    for doc in docs:
        previous = text_rows_by_file_id.get(doc["file_id"])
        doc["existing_doc_json"] = (previous or {}).get("doc_json") or build_doc_json_rel_path(doc["file_id"])
        doc["_indexed"] = bool(previous)
        doc["_resume_refresh"] = pending.get(doc["file_id"])
        if previous and previous.get("source_text_ref"):
            doc["out_stem"] = Path(previous["source_text_ref"]).stem
        doc["_reprocess_pages"] = options.reprocess_pages.get(doc["file_id"], ())
        doc["_force"] = (bool(doc["_reprocess_pages"])
                         or doc["file_id"] in included_map and not skip_included
                         or doc["file_id"] in excluded_map and options.reprocess_excluded)
    excluded_index = MapIndex.generate_index(source.root_id, source.employee_count, excluded_map)

    return {
        "index_path": index_path,
        "output_dir": options.out,
        "signature": signature,
        "provenance": provenance,
        "preserve_existing_on_failure": options.preserve_existing_on_failure or options.task_engine,
        "included_path": included_path,
        "excluded_path": excluded_path,
        "report_path": report_path,
        "source": source,
        "included_index": included_index,
        "excluded_index": excluded_index,
        "included_map": included_map,
        "excluded_map": excluded_map,
        "text_rows_by_file_id": text_rows_by_file_id,
        "download_workers": download_workers,
        "extract_workers": extract_workers,
        "max_in_flight": max_in_flight,
        "flush_every": flush_every,
        "log_every": log_every,
        "skip_included": skip_included,
        "skip_excluded": skip_excluded,
        "runtime_issues": [],
        "stats": stats,
        "docs": docs,
    }


def apply_extraction_result(
    result: dict[str, Any],
    *,
    stats: dict[str, Any],
    items: list[dict[str, Any]],
    included_map: dict[str, IndexFile],
    excluded_map: dict[str, IndexFile],
    text_rows_by_file_id: dict[str, dict[str, object]],
    preserve_existing_on_failure: bool = False,
    output_dir: str | None = None,
) -> None:
    items.append(dict(result))
    if result["status"] == "success":
        stats["succeeded"] += 1
        stats["ocr_pages"] = stats.get("ocr_pages", 0) + int(result.get("ocr_pages", 0))
        stats["used_ocr"] = stats.get("used_ocr", 0) + int(bool(result.get("ocr_pages")))
        if result.get("selected_mode") == "vertical":
            stats["used_vertical"] += 1
        file_id = result.get("file_id")
        if file_id:
            employee = result.get("employee") or "unknown"
            text_rows_by_file_id[file_id] = build_text_extraction_row(
                employee=employee,
                employee_id=result.get("employee_id"),
                file_id=file_id,
                file_name=result.get("file_name"),
                drive_path=result.get("drive_path"),
                source_kind=result.get("source_kind"),
                archive_file_id=result.get("archive_file_id"),
                archive_member_path=result.get("archive_member_path"),
                source_text_ref=result.get("source_text_ref"),
                doc_json=result.get("doc_json"),
                has_text_layer=result.get("has_text_layer"),
                selected_mode=result.get("selected_mode"),
                tried_vertical=result.get("tried_vertical"),
                normal_quality=result.get("normal_quality"),
                vertical_quality=result.get("vertical_quality"),
            )
            included_map[file_id] = IndexFile(
                employee=employee,
                employee_id=result.get("employee_id"),
                local=bool(result.get("local")),
                file_id=file_id,
                file_name=result.get("file_name"),
                drive_path=result.get("drive_path"),
                outputs=Outputs(
                    text_csv=build_employee_csv_rel_path(employee),
                    doc_json=result.get("doc_json"),
                ),
            )
            excluded_map.pop(file_id, None)
        return

    stats["failed"] += 1
    stage = result.get("stage")
    if stage == "download":
        stats["download_failed"] += 1
    elif stage == "extract":
        stats["extract_failed"] += 1
        if result.get("reason") == "missing_text_layer":
            stats["excluded_missing_text_layer"] += 1

    if stage == "selection":
        return  # Invalid scope must not unpublish a valid previous document.
    doc_info = result.get("doc") or {}
    file_id = doc_info.get("file_id")
    if file_id:
        if (preserve_existing_on_failure and file_id in included_map
                and file_id in text_rows_by_file_id):
            if output_dir is None:
                raise ValueError("output_dir is required to preserve a failed extraction as backup")
            backup = preserve_document(output_dir, text_rows_by_file_id[file_id].get("doc_json"))
            if backup:
                items[-1]["backup_doc_json"] = backup
                items[-1]["retained_existing"] = True
        text_rows_by_file_id.pop(file_id, None)
        included_map.pop(file_id, None)
        excluded_map[file_id] = IndexFile(
            employee=doc_info.get("employee") or "unknown",
            employee_id=doc_info.get("employee_id"),
            local=bool(doc_info.get("local")),
            file_id=file_id,
            file_name=doc_info.get("file_name"),
            drive_path=doc_info.get("drive_path"),
            reason=result.get("reason"),
            type="file",
        )


def finalize_extraction_run(
    *,
    options: ExtractDocumentsFromIndexOptions,
    state: dict[str, Any],
    items: list[dict[str, Any]],
    start_ts: float,
) -> dict[str, Any]:
    included_index = state["included_index"]
    excluded_index = state["excluded_index"]
    included_map = state["included_map"]
    excluded_map = state["excluded_map"]
    text_rows_by_file_id = state["text_rows_by_file_id"]

    included_index.files = dict(included_map)
    excluded_index.files = dict(excluded_map)
    update_index_meta(included_index)
    update_index_meta(excluded_index)
    included_index.save_index(state["included_path"])
    excluded_index.save_index(state["excluded_path"])
    employee_csv_files = write_text_extraction_rows(options.out, text_rows_by_file_id)
    # A selective retry can leave indexed JSONs without CSV rows. Never prune
    # the only remaining copy of those documents as if they were obsolete.
    if included_map.keys() != text_rows_by_file_id.keys():
        raise ValueError(
            f"Documents/CSV: senza riga={len(included_map.keys() - text_rows_by_file_id.keys())}, "
            f"senza indice={len(text_rows_by_file_id.keys() - included_map.keys())}. "
            "Pulizia JSON annullata."
        )
    if not options.task_engine:
        prune_stale_text_extraction_docs(options.out, text_rows_by_file_id)

    issues = [
        {
            "code": str(item.get("stage") or "processing_error"),
            "source_file_id": str((item.get("doc") or {}).get("file_id") or ""),
            "message": str(item.get("reason") or "processing_failed"),
        }
        for item in items
        if item.get("status") != "success"
    ]
    partial_documents = sum(bool(item.get("page_errors")) for item in items)
    state["stats"]["partial_documents"] = partial_documents
    for item in items:
        for failure in item.get("page_errors", []):
            issues.append(
                {
                    "code": "page_extraction_error",
                    "source_file_id": item["file_id"],
                    "page_no": failure["page_no"],
                    "message": failure["error"],
                }
            )
    issues.extend(dict(issue) for issue in state.get("runtime_issues", []))

    payload = {
        **build_stage_report(
            stage="extract_documents_from_index",
            inputs={
                "source_index": state["index_path"],
                "source_file_ids": list(options.file_ids),
                "reprocess_pages": options.reprocess_pages,
                "output_dir": options.out,
                "ocr_enabled": options.ocr.enabled,
                "ocr_provenance": state["provenance"],
                "ocr_language": options.ocr.language,
                "skip_included": state["skip_included"],
                "skip_excluded": state["skip_excluded"],
            },
            outputs={
                "included_index": state["included_path"],
                "excluded_index": state["excluded_path"],
                "employee_csv_files": employee_csv_files,
                "report_json": state["report_path"],
                **({"ocr_profile_json": state["profile_report"]} if state.get("profile_report") else {}),
            },
            stats=state["stats"],
            row_totals={"items": len(items), "issues": len(issues)},
            items=items,
            issues=issues,
            status="interrupted"
            if int(state["stats"].get("interrupted") or 0)
            else ("warning" if partial_documents or state["stats"]["failed"] else "ok"),
        ),
        "duration_s": round(time.time() - start_ts, 3),
    }
    ensure_dir(os.path.dirname(state["report_path"]) or ".")
    write_json(state["report_path"], payload)
    return payload


__all__ = [
    "apply_extraction_result",
    "finalize_extraction_run",
    "prepare_extraction_run",
    "process_many_index_documents",
    "process_one_index_document",
]
