from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, Iterable

from core.drive.text_extraction_csv import (
    find_text_extraction_csvs,
    read_text_extraction_rows,
)
from core.drive.fs_utils import atomic_output
from core.reporting import build_stage_report, compact_stage_report

from .options import (
    DEFAULT_MANIFEST_GLOB,
    DEFAULT_MAX_PATTERN_EXAMPLES,
    DEFAULT_MAX_UNMATCHED_EXAMPLES_PER_FILE,
    DEFAULT_OUT_NAME,
    DEFAULT_PAGES_NAME,
    ExtractEventsFromTextOptions,
    default_input_dir,
    default_output_dir,
    default_report_json_path,
)
from .page_analysis import base_process_result, parse_document_pages
from .source_context import (
    load_manifest_document,
    resolve_source_context,
    resolve_source_path,
)
from .writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from .stream_outputs import EventOutputWriter
from .page_checkpoint import _version
from .selective_pages import PreviousPublication, input_identities
from .versioning import new_run, current_parser, utc_now, parser_config, document_fingerprint
from core.pipeline.fingerprints import fingerprint
from core.pipeline.completion import track_progress
from core.drive.io_json import write_json
from core.pipeline.task_store import run_lease

logger = logging.getLogger(__name__)


def _process_one_document(
    row: dict[str, Any],
    *,
    input_dir: str | None,
    max_unmatched_examples_per_file: int,
    checkpoint_dir: Path | None = None,
    previous_publication: PreviousPublication | None = None,
    payload_override: dict[str, Any] | None = None,
    approved_replay=None,
) -> tuple[
    dict[str, Any],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    source_context = resolve_source_context(row, {}, input_dir=input_dir)
    payload = payload_override if payload_override is not None else load_manifest_document(row, input_dir=input_dir)
    if payload is None:
        result = base_process_result(source_context)
        result["error_code"] = "missing_document_extraction_doc"
        result["error"] = (
            "MISSING_DOCUMENT_EXTRACTION_DOC: canonical document payload is required "
            "and could not be loaded"
        )
        result["_input_fingerprint"] = document_fingerprint(row, None, input_dir)
        return result, [], [], [], []

    source_context = resolve_source_context(row, payload, input_dir=input_dir)
    source_path = resolve_source_path(
        row,
        payload,
        fallback=source_context["source_file_ref"] or source_context["source_doc_json"],
    )
    input_fingerprint = document_fingerprint(row, payload, input_dir)
    try:
        retained, origins = ({}, {}) if previous_publication is None else (
            previous_publication.for_document(source_context["source_doc_json"], input_fingerprint))
        parsed = parse_document_pages(
            document=payload,
            source_context=source_context,
            source_path=source_path,
            max_unmatched_examples_per_file=max_unmatched_examples_per_file,
            checkpoint_dir=checkpoint_dir,
            retained_pages=retained,
            approved_replay=approved_replay,
        )
        parsed[0]["_retained_page_runs"] = origins
        parsed[0]["_input_fingerprint"] = input_fingerprint
        return parsed
    except Exception as exc:
        result = base_process_result(source_context)
        result["error_code"] = "processing_error"
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["_input_fingerprint"] = input_fingerprint
        return result, [], [], [], []


def _process_many_text_rows(
    text_rows: Iterable[dict[str, Any]],
    *,
    output_dir: str | None = None,
    out_name: str = DEFAULT_OUT_NAME,
    pages_name: str = DEFAULT_PAGES_NAME,
    input_dir: str | None = None,
    manifest_glob: str = DEFAULT_MANIFEST_GLOB,
    max_pattern_examples: int = DEFAULT_MAX_PATTERN_EXAMPLES,
    max_unmatched_examples_per_file: int = DEFAULT_MAX_UNMATCHED_EXAMPLES_PER_FILE,
    only_incomplete_pages: bool = False,
    baseline_report_path: str | None = None,
) -> dict[str, Any]:
    del max_pattern_examples
    output_dir = output_dir or default_output_dir()
    documents = list(text_rows)
    _version.cache_clear()
    run = new_run(parser_config(max_unmatched_examples_per_file))
    if _version() != run["code_fingerprint"]:
        raise RuntimeError("Parser changed while starting extraction")
    history = Path(output_dir) / ".runs" / (run["run_id"] + ".json")
    write_json(str(history), run)
    input_fingerprints = []
    document_fingerprints = {}
    page_parser_runs = {}
    retained_parser_runs = {}

    stats: dict[str, Any] = {
        "files_total": len(documents),
        "files_processed": 0,
        "files_error": 0,
        "files_with_events": 0,
        "files_without_events": 0,
        "pages_total": 0,
        "pages_relevant": 0,
        "pages_skipped_non_event": 0,
        "pages_error": 0,
        "rows_considered": 0,
        "rows_with_events": 0,
        "rows_without_events": 0,
        "events_extracted": 0,
        "events_dropped_missing_year_month": 0,
        "coverage_ratio_relevant_pages": None,
    }
    issues: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []
    writer = EventOutputWriter(Path(output_dir), out_name.strip() or DEFAULT_OUT_NAME,
                               pages_name.strip() or DEFAULT_PAGES_NAME, versioned=True)
    pages_missing_year_month = 0
    low_coverage_pages = 0

    with writer:
        previous = None
        expected_identities = None
        checkpoint_root = Path(output_dir) / ".page_checkpoints"
        if only_incomplete_pages:
            aggregate, expected_identities = input_identities(documents, input_dir)
            previous = PreviousPublication.load(writer.paths, aggregate, expected_identities, baseline_report_path)
            # Same baseline and parser resume interrupted work; a new publication
            # opens a new retry namespace even when the parser has not changed.
            checkpoint_root = checkpoint_root / "selective" / (
                previous.manifest["run_id"] if previous is not None else "initial")
        for index, row in enumerate(track_progress(documents, total=len(documents), stage="Parse Documents | parsing documenti"), start=1):
            result, event_rows, page_rows, missing_pages, low_cov_pages = _process_one_document(
                row,
                input_dir=input_dir,
                max_unmatched_examples_per_file=max_unmatched_examples_per_file,
                checkpoint_dir=checkpoint_root,
                previous_publication=previous,
            )

            digest = result.pop("_input_fingerprint")
            doc_ref = result["source_doc_json"]
            if only_incomplete_pages and (result["status"] != "ok" or expected_identities.get(doc_ref) != digest):
                raise RuntimeError(f"Selective publication cancelled for {doc_ref}: "
                                   f"{result.get('error') or 'input changed during extraction'}")
            input_fingerprints.append(digest)
            document_fingerprints[doc_ref] = digest
            origins = result.pop("_retained_page_runs", {})
            page_parser_runs.update(origins)
            if previous is not None:
                for run_id in set(origins.values()):
                    retained_parser_runs[run_id] = previous.runs[run_id]
            items.append(
                {
                    key: value
                    for key, value in result.items()
                    if key not in {"output_events_csv", "output_pages_csv"}
                }
            )
            writer.append(event_rows, page_rows)
            pages_missing_year_month += len(missing_pages)
            low_coverage_pages += len(low_cov_pages)

            if result["status"] != "ok":
                stats["files_error"] += 1
                issues.append(
                    {
                        "code": str(result.get("error_code") or "processing_error"),
                        "source_doc_json": str(result.get("source_doc_json") or ""),
                        "source_file_name": str(result.get("source_file_name") or ""),
                        "message": str(result.get("error") or "processing_error"),
                    }
                )
                logger.error("Error processing %s: %s", result["source_doc_json"], result["error"])
                continue

            undated = {page["page_no"]: page["undated_events"] for page in missing_pages}
            for page in page_rows:
                if str(page["decision"]).startswith("error_"):
                    issues.append({
                        "code": page["decision"],
                        "source_doc_json": page["source_doc_json"],
                        "page_no": page["page_no"],
                        "message": page.get("parse_error") or page["decision_reason"],
                        "source_file_id": page.get("source_file_id"),
                        "source_file_name": page.get("source_file_name"),
                        **({"undated_events": undated[page["page_no"]]} if page["page_no"] in undated else {}),
                    })

            stats["files_processed"] += 1
            if int(result["events_extracted"]) > 0:
                stats["files_with_events"] += 1
            else:
                stats["files_without_events"] += 1

            for key in (
                "pages_total",
                "pages_relevant",
                "pages_skipped_non_event",
                "pages_error",
                "rows_considered",
                "rows_with_events",
                "rows_without_events",
                "events_extracted",
                "events_dropped_missing_year_month",
            ):
                stats[key] += int(result.get(key) or 0)

            if index % 500 == 0:
                logger.info(
                    "Processed %s/%s documents (events=%s)",
                    index,
                    len(documents),
                    stats["events_extracted"],
                )

        if stats["rows_considered"] > 0:
            stats["coverage_ratio_relevant_pages"] = round(
                stats["rows_with_events"] / stats["rows_considered"],
                6,
            )


        stats['review_pages'] = writer.review_count
        stats['non_attendance_pages'] = writer.non_attendance_count
        stats['quality_states'] = dict(writer.quality_states)
        stats['parser_disagreement_pages'] = writer.disagreement_count
        stats['pages_retained'] = sum(int(item.get('pages_retained') or 0) for item in items)
        stats['pages_reparsed'] = sum(int(item.get('pages_reparsed') or 0) for item in items)
        stats['pages_checkpoint_reused'] = sum(int(item.get('pages_checkpoint_reused') or 0) for item in items)
        stats['parser_checkpoints_reused'] = sum(int(item.get('parser_checkpoints_reused') or 0) for item in items)
        current = current_parser()
        if any(run[key] != value for key, value in current.items()):
            raise RuntimeError("Parser changed during extraction; publication cancelled")
        run.update(status="incomplete" if stats["files_error"] or stats["pages_error"] else "complete",
                   finished_at=utc_now(), input_fingerprint=fingerprint(input_fingerprints),
                   stats=stats, document_fingerprints=document_fingerprints,
                   only_incomplete_pages=only_incomplete_pages,
                   page_parser_runs=page_parser_runs, retained_parser_runs=retained_parser_runs,
                   mixed_parser_versions=any(old["parser_fingerprint"] != run["parser_fingerprint"]
                                             for old in retained_parser_runs.values()))
        writer.set_manifest(run)

        report = build_stage_report(
            stage="extract_events_from_documents",
            status="warning" if issues or writer.review_count else "ok",
            inputs={
                "input_mode": "employee_manifest_csv",
                "parser_run": run,
                "input_dir": os.path.abspath(input_dir) if input_dir else None,
                "output_dir": os.path.abspath(output_dir),
                "manifest_glob": manifest_glob,
                "out_name": out_name,
                "pages_name": pages_name,
            },
            outputs=writer.outputs,
            stats=stats,
            row_totals={
                "items": len(items),
                "issues": len(issues),
                "event_rows": writer.event_count,
                "page_rows": writer.page_count,
                "pages_missing_year_month": pages_missing_year_month,
                "low_coverage_pages": low_coverage_pages,
            },
            items=items,
            issues=issues,
        )
        if baseline_report_path:
            report["outputs"]["report_json"] = str(Path(baseline_report_path).resolve())
            writer.set_report(baseline_report_path, compact_stage_report(report))

    write_json(str(history), run)
    return report


def process_many_text_rows(text_rows, **kwargs):
    output_dir = Path(kwargs.get('output_dir') or default_output_dir())
    with run_lease(output_dir / '.event-writer.lock'):
        return _process_many_text_rows(text_rows, **kwargs)


def process_one_text_row(
    row: dict[str, Any],
    *,
    output_dir: str | None = None,
    out_name: str = DEFAULT_OUT_NAME,
    pages_name: str = DEFAULT_PAGES_NAME,
    input_dir: str | None = None,
    max_pattern_examples: int = DEFAULT_MAX_PATTERN_EXAMPLES,
    max_unmatched_examples_per_file: int = DEFAULT_MAX_UNMATCHED_EXAMPLES_PER_FILE,
) -> dict[str, Any]:
    del max_pattern_examples
    report = process_many_text_rows(
        [row],
        output_dir=output_dir,
        out_name=out_name,
        pages_name=pages_name,
        input_dir=input_dir,
        manifest_glob=DEFAULT_MANIFEST_GLOB,
        max_unmatched_examples_per_file=max_unmatched_examples_per_file,
    )
    items = report.get("items") or []
    if not items:
        source_context = resolve_source_context(row, {}, input_dir=input_dir)
        result = base_process_result(source_context, error="No rows processed")
        result["error_code"] = "processing_error"
        return result

    item = dict(items[0])
    outputs = report.get("outputs") or {}
    item["output_events_csv"] = outputs.get("events_csv")
    item["output_pages_csv"] = outputs.get("pages_csv")
    return item


def extract_events_from_documents_dir(
    *,
    input_dir: str | None = None,
    output_dir: str | None = None,
    out_name: str = DEFAULT_OUT_NAME,
    pages_name: str = DEFAULT_PAGES_NAME,
    report_json: str | None = None,
    manifest_glob: str = DEFAULT_MANIFEST_GLOB,
    max_pattern_examples: int = DEFAULT_MAX_PATTERN_EXAMPLES,
    max_unmatched_examples_per_file: int = DEFAULT_MAX_UNMATCHED_EXAMPLES_PER_FILE,
    only_incomplete_pages: bool = False,
) -> dict[str, Any]:
    del max_pattern_examples
    input_dir = input_dir or default_input_dir()
    output_dir = output_dir or default_output_dir()
    report_json = report_json or default_report_json_path()
    input_base = Path(input_dir)
    employee_csv_files = find_text_extraction_csvs(input_base)
    if not employee_csv_files:
        raise FileNotFoundError(
            "NO_DOCUMENT_EXTRACTION_MANIFESTS: no employee manifest CSV files were found in "
            f"{input_base}"
        )

    report = process_many_text_rows(
        read_text_extraction_rows(employee_csv_files, hydrate_text=False),
        output_dir=output_dir,
        out_name=out_name,
        pages_name=pages_name,
        input_dir=input_dir,
        manifest_glob=manifest_glob,
        max_unmatched_examples_per_file=max_unmatched_examples_per_file,
        only_incomplete_pages=only_incomplete_pages,
        baseline_report_path=report_json,
    )
    report["outputs"]["report_json"] = str(Path(report_json).resolve())
    return report


def run_from_options(options: ExtractEventsFromTextOptions) -> dict[str, Any]:
    return extract_events_from_documents_dir(
        input_dir=options.input_dir,
        output_dir=options.output_dir,
        out_name=options.out_name,
        pages_name=options.pages_name,
        report_json=options.report_json,
        manifest_glob=options.manifest_glob,
        max_pattern_examples=options.max_pattern_examples,
        max_unmatched_examples_per_file=options.max_unmatched_examples_per_file,
        only_incomplete_pages=options.only_incomplete_pages,
    )


__all__ = [
    "extract_events_from_documents_dir",
    "process_many_text_rows",
    "process_one_text_row",
    "run_from_options",
]

