"""Deterministic reconstruction of canonical documents from page checkpoints."""

from core.documents.ocr import OcrError
from core.documents.quality import score_text_quality, select_best_text


def failed_page(number, error):
    return {"text": "", "normal_text": "", "vertical_text": None,
            "layout": {"page_no": number, "width": 0, "height": 0, "words": [], "lines": []},
            "metadata": {"page_no": number, "method": "blank", "has_text_layer": False,
                         "tried_vertical": False, "error": error, "ocr_reason": None,
                         "normal_quality": score_text_quality(""),
                         "selected_quality": score_text_quality(""), "ocr_confidence": None}}


def combine_page_records(records, *, min_normal_score, min_score_delta,
                         native_candidates=False):
    records = sorted(records, key=lambda record: record["metadata"]["page_no"])
    metadata = [record["metadata"] for record in records]
    normal = "\n".join(record["normal_text"] for record in records)
    vertical = [record["vertical_text"] for record in records
                if record["vertical_text"] is not None]
    errors = [{"page_no": page["page_no"], "error": page["error"]}
              for page in metadata if page.get("error")]
    if native_candidates:
        if not any(page["has_text_layer"] for page in metadata) and not errors and not all(p.get("blank_verified") for p in metadata):
            raise ValueError("PDF_HAS_NO_TEXT_LAYER")
        selection = select_best_text(
            normal, lambda: "\n".join(record["vertical_text"] or "" for record in records),
            min_normal_score, min_score_delta,
        )
        text, mode = selection["text"], selection["mode"]
        tried_vertical = selection["tried_vertical"]
        vertical_quality = selection["vertical_quality"]
        for record in records:
            page_text = record["vertical_text"] if mode == "vertical" else record["normal_text"]
            record["metadata"].update(
                method=mode if page_text else "blank", tried_vertical=tried_vertical,
                selected_quality=score_text_quality(page_text or ""),
            )
    else:
        text = "\n".join(record["text"] for record in records)
        modes = {page["method"] for page in metadata if page["method"] != "blank"}
        mode = next(iter(modes)) if len(modes) == 1 else "mixed"
        tried_vertical = any(page["tried_vertical"] for page in metadata)
        vertical_quality = score_text_quality("\n".join(vertical)) if vertical else None
    if not text.strip():
        if errors:
            raise OcrError(str(errors[0]["error"]))
        if not metadata or not all(p.get("blank_verified") for p in metadata):
            raise ValueError("Extracted text is empty after native/OCR attempts")
        mode = "blank"
    return {"text": text, "mode": mode,
            "has_text_layer": any(page["has_text_layer"] for page in metadata),
            "tried_vertical": tried_vertical, "normal_quality": score_text_quality(normal),
            "vertical_quality": vertical_quality, "pages": metadata, "page_errors": errors,
            "ocr_pages": sum(page["method"] == "ocr" for page in metadata),
            "layout": {"page_count": len(records),
                       "pages": [record["layout"] for record in records]}}
