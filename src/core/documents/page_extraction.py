from __future__ import annotations

from io import BytesIO
import logging
import re

import pdfplumber
import pymupdf
from core.pipeline.task_signals import is_signalled
from core.documents.native_recovery import recover_native

from core.documents.ocr import OcrError, recognize_page
from core.documents.ocr_options import OcrOptions
from core.documents.quality import score_text_quality, select_best_text
from core.pdf import extract_page_layout, extract_page_text


logger = logging.getLogger(__name__)


def ocr_reason(
    page, native_text: str, layout: dict, options: OcrOptions, min_normal_score: float
) -> str | None:
    """Conservative page heuristic: short digital pages alone do not require OCR."""
    if not native_text.strip():
        if page.images or page.curves or page.lines or page.rects or page.chars:
            return "no_usable_text"
        return None  # An actually empty PDF page.
    # In these unmapped fonts even the padding spaces are rendered as glyph zero.
    if "(cid:0)(cid:0)" in native_text:
        cid_tokens = re.findall(r"\(cid:\d+\)", native_text)
        if sum(map(len, cid_tokens)) > len(native_text) / 2:
            return "unmapped_pdf_glyphs"
    page_area = float(page.width * page.height)
    for image in page.images:
        x0, y0 = max(page.bbox[0], image["x0"]), max(page.bbox[1], image["top"])
        x1, y1 = min(page.bbox[2], image["x1"]), min(page.bbox[3], image["bottom"])
        if max(0, x1 - x0) * max(0, y1 - y0) < page_area * options.min_image_area_ratio:
            continue
        # Inspect the image region so a native header cannot hide a scanned body.
        region_words = [
            w
            for w in layout["words"]
            if x0 <= (w["x0"] + w["x1"]) / 2 <= x1 and y0 <= (w["y0"] + w["y1"]) / 2 <= y1
        ]
        chars = sum(len(w["text"]) for w in region_words)
        lines = {w["line_id"] for w in region_words}
        if chars < options.min_native_chars or len(lines) < options.min_native_lines:
            return "image_region_without_sufficient_text"
    quality = score_text_quality(native_text)
    if quality["score"] < min_normal_score and (
        len(native_text.strip()) >= options.min_native_chars or quality["replacement_ratio"] > 0
    ):
        return "low_native_quality"
    return None


def extract_page_record(
    page, *, min_normal_score, min_score_delta, ocr, native_candidates=False, mupdf_page=None,
):
    """Extract an independent page, retaining original numbering and failure details."""
    index = page.page_number
    native_text = selected_text = ""
    vertical_text = None
    mode = "blank"
    reason = error = confidence = None
    tried_vertical = has_text_layer = blank_verified = False
    layout = {"page_no": index, "width": float(page.width), "height": float(page.height),
              "words": [], "lines": []}
    try:
        has_text_layer = bool(page.chars)
        native_text = extract_page_text(page)
        selected_text = native_text
        mode = "normal" if native_text.strip() else "blank"
        layout = extract_page_layout(page, page_index=index)
        native_text, layout = recover_native(page, mupdf_page, native_text, layout, min_normal_score)
        selected_text = native_text
        if native_text.strip():
            mode = 'normal'
            has_text_layer = True
            def vertical_text_factory():
                nonlocal vertical_text
                vertical_text = native_text if layout.get("native_backend") == "pymupdf" else extract_page_text(page, vertical=True)
                return vertical_text

            if native_candidates:
                vertical_text_factory()
            else:
                selection = select_best_text(native_text, vertical_text_factory,
                                             min_normal_score, min_score_delta)
                selected_text, mode = selection["text"], selection["mode"]
                tried_vertical = selection["tried_vertical"]
        if ocr.enabled:
            reason = ocr_reason(page, selected_text, layout, ocr, min_normal_score)
        if reason:
            recognized = recognize_page(page, ocr)
            text = "\n".join(line["text"] for line in recognized["lines"])
            if not text.strip() and not recognized.get("raster_blank"):
                raise OcrError(f"ocr_empty_page: page {index}")
            if recognized["words"]:
                confidence = round(sum(w["confidence"] for w in recognized["words"])
                                   / len(recognized["words"]), 3)
            layout, selected_text, mode = recognized, text, "ocr" if text.strip() else "blank"
        blank_verified = mode == 'blank' and (layout.get('raster_blank', False) or not (
            page.images or page.chars or page.lines or page.curves or page.rects))
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        if not is_signalled():
            logger.warning("Page %s: %s", index, error)
    finally:
        page.close()
    return {
        "text": selected_text, "normal_text": native_text, "vertical_text": vertical_text,
        "layout": layout,
        "metadata": {"page_no": index, "method": mode, "has_text_layer": has_text_layer,
                     "ocr_reason": reason, "tried_vertical": tried_vertical, "error": error,
                     "normal_quality": score_text_quality(native_text),
                     "selected_quality": score_text_quality(selected_text),
                     "ocr_confidence": confidence, "ocr_engine": layout.get("ocr_engine"),
                     "ocr_fallback": layout.get("ocr_fallback", False), "blank_verified": bool(blank_verified and not error)},
    }


def extract_document_pages(
    pdf_bytes: bytes, *, min_normal_score: float, min_score_delta: float,
    ocr: OcrOptions, document_label: str = "PDF",
) -> dict:
    """Sequential adapter, sharing page extraction with persistent range workers."""
    from core.documents.page_results import combine_page_records

    records = []
    with pdfplumber.open(BytesIO(pdf_bytes)) as pdf, pymupdf.open(stream=pdf_bytes, filetype="pdf") as native:
        total_pages = len(pdf.pages)
        logger.info("PDF opened: %s | %s pages", document_label, total_pages)
        for page in pdf.pages:
            index = page.page_number
            if index == 1:
                logger.info("Page %s/%s started: %s", index, total_pages, document_label)
            records.append(extract_page_record(
                page, min_normal_score=min_normal_score,
                min_score_delta=min_score_delta, ocr=ocr, mupdf_page=native[index-1],
            ))
            if index == total_pages:
                logger.info("Page %s/%s finished: %s", index, total_pages, document_label)
    return combine_page_records(records, min_normal_score=min_normal_score,
                                min_score_delta=min_score_delta)
