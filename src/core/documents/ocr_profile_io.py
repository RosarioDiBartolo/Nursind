"""Publish per-range OCR sidecars and aggregate only newly observed calls."""
from pathlib import Path
import logging

from core.documents.ocr_profile import capture_profiles
from core.documents.ocr_metrics import summarize_profiles
from core.documents.task_workers import extract_range
from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress

logger = logging.getLogger(__name__)


def profiled_extract_range(output, document_id, *args):
    with capture_profiles(document_id) as profiles:
        try:
            return extract_range(*args)
        finally:
            try:
                write_json(str(output), {"document_id": document_id, "pages": list(profiles.values())})
            except OSError:
                # A diagnostics I/O failure cannot invalidate valid extraction.
                logger.warning("OCR profile sidecar write failed for document=%s", document_id)


def publish_profile_summary(directory, *, stats, wall_seconds, resources, expected_ranges=None, provenance=None):
    directory = Path(directory)
    ranges = sorted(directory.glob("range-*.json"))
    pages = []
    failed = 0
    for path in track_progress(ranges, total=len(ranges), stage="Aggregate OCR profiles"):
        try:
            pages.extend(load_json(str(path))["pages"])
        except (OSError, ValueError, KeyError, TypeError):
            failed += 1
    summary = summarize_profiles(pages, wall_seconds=wall_seconds)
    incomplete = (stats.get("interrupted") or stats.get("failed") or summary["ocr_pages_failed"]
                  or failed or (expected_ranges is not None and len(ranges) != expected_ranges)
                  or summary["ocr_pages_succeeded"] < stats.get("ocr_pages_executed", 0))
    status = "partial" if incomplete else "success"
    path = directory / "summary.json"
    write_json(str(path), {"status": status, "range_reports": len(ranges), "failed_range_reports": failed,
                          "expected_ranges": expected_ranges, "resources": resources, "provenance": provenance,
                          "pages_executed": stats.get("pages_executed", 0),
                          "pages_reused": stats.get("pages_reused", 0),
                          "documents_reused": stats.get("documents_reused", 0) + stats.get("skipped_included", 0),
                          "ocr_profile": summary})
    logger.info("OCR profile %s | new OCR pages=%s calls=%s range reports=%s | %s",
                status, summary["ocr_pages_attempted"], summary["ocr_calls"], len(ranges), path)
    return str(path)
