"""Process-safe inspection, page checkpoints and canonical document publication."""

from pathlib import Path
import os

import pdfplumber
import pymupdf

from core.documents.page_extraction import extract_page_record, ocr_reason
from core.documents.quality import select_best_text, score_text_quality
from core.documents.page_results import combine_page_records, failed_page
from core.documents.workers import extract_and_write
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import file_digest, fingerprint


def read_page_checkpoint(path):
    try:
        payload = load_json(str(path))
        if fingerprint(payload["record"]) == payload["sha256"]:
            return payload["record"]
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


def reusable_native(record, page, ocr, min_normal_score, min_score_delta):
    if not record:
        return None
    meta = record['metadata']
    if meta.get('error') or meta.get('ocr_reason') or meta.get('method') == 'ocr':
        # A raster explicitly proved blank can be retained across OCR versions.
        if not meta.get('error') and record['layout'].get('raster_blank'):
            meta['blank_verified'] = True
            return record
        return None
    if meta.get('method') == 'blank':
        if page.images or page.chars or page.lines or page.curves or page.rects:
            return None
        meta['blank_verified'] = True
        return record
    native = record['normal_text']
    if not native.strip():
        return None
    if not ocr.enabled:
        return None  # document-wide native selection requires all candidates
    if ocr_reason(page, native, record['layout'], ocr, min_normal_score):
        return None
    from core.pdf import extract_page_text
    selection = select_best_text(native, lambda: record['vertical_text'] or extract_page_text(page, vertical=True),
                                 min_normal_score, min_score_delta)
    record['text'] = selection['text']
    meta.update(method=selection['mode'], tried_vertical=selection['tried_vertical'],
                selected_quality=score_text_quality(selection['text']))
    return record


def extract_range(path, first, last, directory, ocr, min_normal_score, min_score_delta, previous_directory=None):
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
    processed = reused = 0
    with pdfplumber.open(path) as pdf, pymupdf.open(path) as native:
        for number in range(first, last + 1):
            artifact = root / f"page-{number}.json"
            record = read_page_checkpoint(artifact)
            if record and (record["metadata"].get("error") or record["metadata"].get("ocr_fallback")):
                record = None
            if record is None and previous_directory and Path(previous_directory) != root:
                record = reusable_native(read_page_checkpoint(Path(previous_directory) / f'page-{number}.json'),
                                         pdf.pages[number-1], ocr, min_normal_score, min_score_delta)
                if record is not None:
                    write_json(str(artifact), {'record':record, 'sha256':fingerprint(record)})
            if record is None:
                record = extract_page_record(
                    pdf.pages[number - 1], min_normal_score=min_normal_score,
                    min_score_delta=min_score_delta, ocr=ocr,
                    native_candidates=not ocr.enabled, mupdf_page=native[number-1],
                )
                write_json(str(artifact), {"record": record, "sha256": fingerprint(record)})
                processed += 1
            else:
                reused += 1
            error = record["metadata"].get("error")
            if error:
                errors.append({"page_no": number, "error": error})
            pages.append({"number": number, "artifact": str(artifact),
                          "sha256": file_digest(artifact), "error": error})
            # Persist after every page so a killed range resumes inside the range.
            write_json(str(manifest), {"pages": pages + [item for key, item in previous.items()
                                                        if key > number]})
    result = {"artifact": str(manifest), "first": first, "last": last,
              "artifacts": pages,
              "page_errors": errors, "pages_executed": processed, "pages_reused": reused,
              "worker_pid": os.getpid(), "task_state": "partial" if errors else "completed"}
    return result


def assemble_document(doc, options, ranges, source_sha256, signature, source_revision,
                      context_signature, page_directory=None, *, dependencies):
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
            # The directory is bound to this source hash and extraction signature.
            # A failed range publication must not discard independent checkpoints.
            if record is None and page_directory is not None:
                record = read_page_checkpoint(Path(page_directory) / f"page-{number}.json")
            records.append(record if record is not None else failed_page(
                number, result.get("error") or "missing_page_checkpoint"))
    extracted = combine_page_records(
        records, min_normal_score=options.min_normal_score,
        min_score_delta=options.min_score_delta, native_candidates=not options.ocr.enabled,
    )
    result = extract_and_write(
        b"", doc, options.out, options.min_normal_score, options.min_score_delta, options.ocr,
        extracted=extracted,
        provenance={"signature": signature, "source_sha256": source_sha256,
                    "source_revision": source_revision, "context_signature": context_signature,
                    "engine": "task_graph_v1"},
    )
    if result["status"] != "success":
        raise RuntimeError(result["reason"])
    result["artifact"] = str(Path(options.out) / result["doc_json"])
    result["task_state"] = "partial" if result.get("page_errors") else "completed"
    result["ranges"] = [{"first": first, "last": last,
                         "worker_pid": dependencies[key].get("worker_pid")}
                        for key, first, last in ranges]
    return result
