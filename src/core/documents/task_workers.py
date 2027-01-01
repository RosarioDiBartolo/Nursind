"""Process-safe inspection, page checkpoints and canonical document publication."""

from pathlib import Path
import logging
import os

import pdfplumber
import pymupdf

from core.documents.page_extraction import extract_page_record
from core.documents.rapid_ocr import MODEL
from core.documents.versioning import PAGE_CHECKPOINT_CONTRACT, preserve_document
from core.drive.text_extraction_csv import TEXT_EXTRACTION_DOC_SCHEMA_VERSION, build_doc_json_rel_path
from core.documents.page_results import combine_page_records, failed_page
from core.documents.workers import extract_and_write
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_signals import signal

logger = logging.getLogger(__name__)


def read_page_checkpoint(path):
    try:
        payload = load_json(str(path))
        record = payload["record"]
        if (payload.get("contract", PAGE_CHECKPOINT_CONTRACT) == PAGE_CHECKPOINT_CONTRACT
                and fingerprint(record) == payload["sha256"]
                and isinstance(record["metadata"], dict)
                and {"page_no", "method", "has_text_layer", "tried_vertical"} <= record["metadata"].keys()
                and isinstance(record["layout"]["words"], list)
                and isinstance(record["layout"]["lines"], list)
                and isinstance(record["text"], str)
                and isinstance(record["normal_text"], str)
                and (record["vertical_text"] is None or isinstance(record["vertical_text"], str))):
            return record
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def inspect_pdf(path, artifact):
    with pdfplumber.open(path) as pdf:
        result = {"page_count": len(pdf.pages), "path": path, "artifact": artifact}
    if result["page_count"] == 0:
        raise ValueError("PDF has no pages")
    write_json(artifact, result)
    return result


def reusable_page(record, number):
    if not record:
        return False
    meta = record["metadata"]
    return (meta.get("page_no") == number and record["layout"].get("page_no") == number
            and meta.get("method") in {"normal", "vertical", "ocr", "blank"}
            and not meta.get("error")
            and (meta.get("method") != "blank" or meta.get("blank_verified")
                 or record["layout"].get("raster_blank")))


def save_page(path, record):
    write_json(str(path), {"contract": PAGE_CHECKPOINT_CONTRACT,
                           "record": record, "sha256": fingerprint(record)})


def extract_range(path, first, last, directory, ocr, min_normal_score, min_score_delta, previous_directories=None, provenance=None, refresh_pages=()):
    # An already-running pre-M0.5 Windows coordinator may spawn a new
    # worker with the old positional previous_directory argument.
    if isinstance(previous_directories, (str, Path)):
        previous_directories = [(str(previous_directories), None)]
    root = Path(directory)
    manifest = root / f"range-{first}-{last}.json"
    previous = {}
    if manifest.is_file():
        try:
            previous = {page["number"]: page for page in load_json(str(manifest))["pages"]}
        except (OSError, ValueError, KeyError):
            pass
    pages = []
    errors = []
    processed = reused = ocr_processed = ocr_reused = other_ocr = 0
    with pdfplumber.open(path) as pdf, pymupdf.open(path) as native:
        for number in range(first, last + 1):
            artifact = root / f"page-{number}.json"
            record = read_page_checkpoint(artifact)
            if not reusable_page(record, number):
                record = None
                for directory, old_signature in (() if number in refresh_pages else (previous_directories or ())):
                    candidate = read_page_checkpoint(Path(directory) / f"page-{number}.json")
                    if reusable_page(candidate, number):
                        record = candidate
                        record["metadata"].setdefault("ocr_provenance", {
                            "implementation_signature": old_signature, "configuration": None,
                            "origin": "legacy_checkpoint",
                        })
                        save_page(artifact, record)
                        break
            was_reused = record is not None
            if record is None:
                record = extract_page_record(
                    pdf.pages[number - 1], min_normal_score=min_normal_score,
                    min_score_delta=min_score_delta, ocr=ocr,
                    native_candidates=not ocr.enabled, mupdf_page=native[number-1],
                )
                if (record["metadata"].get("method") == "blank"
                        and not record["metadata"].get("error") and not reusable_page(record, number)):
                    # Do not seal a scanned/unverified empty reading as a
                    # successful range merely because OCR was disabled.
                    record["metadata"]["error"] = "unverified_blank"
                if provenance is not None:
                    record["metadata"]["ocr_provenance"] = provenance
                save_page(artifact, record)
                processed += 1
                ocr_processed += int(record["metadata"].get("method") == "ocr")
            else:
                reused += 1
                if record["metadata"]["method"] == "ocr":
                    ocr_reused += 1
                    if ocr.enabled and ocr.engine == "rapidocr" and any(
                        part.get("ocr_engine") != MODEL or part.get("ocr_fallback")
                        for part in (record["metadata"], record["layout"])
                    ):
                        other_ocr += 1
            error = record["metadata"].get("error")
            if error:
                errors.append({"page_no": number, "error": error})
            pages.append({"number": number, "artifact": str(artifact),
                          "sha256": file_digest(artifact), "error": error})
            # Persist after every page so a killed range resumes inside the range.
            write_json(str(manifest), {"pages": pages + [item for key, item in previous.items()
                                                        if key > number]})
            method = record["metadata"]["method"]
            signal("page", "failed" if error else "reused" if was_reused else
                   method if method in {"ocr", "blank"} else "native")
    if other_ocr:
        logger.info("OCR | pages=%d-%d | reused=%d unconfirmed for %s=%d | "
                    "existing checkpoints retained, explicit refresh needed for these pages",
                    first, last, ocr_reused, MODEL, other_ocr)
    result = {"artifact": str(manifest), "first": first, "last": last,
              "artifacts": pages,
              "page_errors": errors, "pages_executed": processed, "pages_reused": reused,
              "ocr_pages_executed": ocr_processed, "ocr_pages_reused": ocr_reused,
              "worker_pid": os.getpid(), "task_state": "partial" if errors else "completed"}
    return result


def assemble_document(doc, options, ranges, source_sha256, signature, source_revision,
                      context_signature, page_directory=None, provenance=None, *, dependencies):
    records = []
    for key, first, last in ranges:
        result = dependencies[key]
        page_files = {}
        if result.get("artifact"):
            try:
                page_files = {page["number"]: page
                              for page in load_json(result["artifact"])["pages"]}
            except (OSError, ValueError, KeyError, TypeError):
                pass
        for number in range(first, last + 1):
            page = page_files.get(number)
            record = None
            try:
                if page and file_digest(page["artifact"]) == page["sha256"]:
                    record = read_page_checkpoint(page["artifact"])
            except OSError:
                pass
            # The directory is bound to this source hash and checkpoint contract.
            # A failed range publication must not discard independent checkpoints.
            if record is None and page_directory is not None:
                record = read_page_checkpoint(Path(page_directory) / f"page-{number}.json")
            if record is not None and (record["metadata"].get("page_no") != number or record["layout"].get("page_no") != number):
                record = None
            records.append(record if record is not None else failed_page(
                number, result.get("error") or "missing_page_checkpoint"))
    extracted = combine_page_records(
        records, min_normal_score=options.min_normal_score,
        min_score_delta=options.min_score_delta, native_candidates=not options.ocr.enabled and not any(
            r["metadata"].get("method") == "ocr" or r["metadata"].get("ocr_reason")
            or (r["metadata"].get("ocr_provenance") or {}).get("configuration", {})
                and r["metadata"]["ocr_provenance"]["configuration"].get("enabled")
            for r in records),
    )
    preserve_document(options.out, build_doc_json_rel_path(doc["file_id"]))
    result = extract_and_write(
        b"", doc, options.out, options.min_normal_score, options.min_score_delta, options.ocr,
        extracted=extracted,
        provenance={"signature": signature, "source_sha256": source_sha256,
                    "source_revision": source_revision, "context_signature": context_signature,
                    "engine": "task_graph_v1", "checkpoint_contract": PAGE_CHECKPOINT_CONTRACT,
                    "artifact_contract": TEXT_EXTRACTION_DOC_SCHEMA_VERSION,
                    "assembly_provenance": provenance},
    )
    if result["status"] != "success":
        raise RuntimeError(result["reason"])
    result["artifact"] = str(Path(options.out) / result["doc_json"])
    result["task_state"] = "partial" if result.get("page_errors") else "completed"
    result["ranges"] = [{"first": first, "last": last,
                         "worker_pid": dependencies[key].get("worker_pid")}
                        for key, first, last in ranges]
    return result
