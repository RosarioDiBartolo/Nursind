from __future__ import annotations

from io import BytesIO
import re
from collections.abc import Callable

import pdfplumber

from core.pdf import extract_page_layout, extract_page_text


_UNMAPPED_CID = re.compile(r"\(cid:\d+\)")

def unmapped_glyph_ratio(text: str) -> float:
    """Share of native text occupied by unmapped PDF character codes."""
    return sum(len(m.group()) for m in _UNMAPPED_CID.finditer(text)) / max(1, len(text))


def score_text_quality(text: str) -> dict:
    total_chars = len(text)
    if total_chars == 0:
        return {
            "score": 0.0,
            "total_chars": 0,
            "printable_ratio": 0.0,
            "alpha_ratio": 0.0,
            "replacement_ratio": 0.0,
            "avg_line_len": 0.0,
        }

    printable_chars = sum(1 for ch in text if ch.isprintable() or ch in "\n\r\t")
    non_ws_chars = [ch for ch in text if not ch.isspace()]
    non_ws_count = len(non_ws_chars)
    alpha_chars = sum(1 for ch in non_ws_chars if ch.isalpha())
    replacement_chars = text.count("\ufffd")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    avg_line_len = sum(len(line) for line in lines) / len(lines) if lines else 0.0

    printable_ratio = printable_chars / total_chars
    alpha_ratio = (alpha_chars / non_ws_count) if non_ws_count else 0.0
    replacement_ratio = replacement_chars / total_chars
    length_score = min(1.0, total_chars / 1500.0)
    line_score = min(1.0, avg_line_len / 20.0)

    score = (
        (0.45 * printable_ratio)
        + (0.30 * min(1.0, alpha_ratio / 0.35))
        + (0.15 * line_score)
        + (0.10 * length_score)
        - min(0.20, replacement_ratio * 4.0)
    )
    score = max(0.0, min(1.0, score * (1.0 - unmapped_glyph_ratio(text))))

    return {
        "score": round(score, 6),
        "total_chars": total_chars,
        "printable_ratio": round(printable_ratio, 6),
        "alpha_ratio": round(alpha_ratio, 6),
        "replacement_ratio": round(replacement_ratio, 6),
        "avg_line_len": round(avg_line_len, 6),
    }


def extract_best_text(
    pdf_bytes: bytes,
    min_normal_score: float,
    min_score_delta: float,
    *,
    include_layout: bool = False,
) -> dict:
    """Preserve document-wide selection while reusing one PDF parse for all modes."""
    with pdfplumber.open(BytesIO(pdf_bytes)) as pdf:
        if not any(bool(page.chars) for page in pdf.pages):
            raise ValueError("PDF_HAS_NO_TEXT_LAYER")
        result = select_best_text(
            "\n".join(extract_page_text(page) for page in pdf.pages),
            lambda: "\n".join(extract_page_text(page, vertical=True) for page in pdf.pages),
            min_normal_score,
            min_score_delta,
        )
        if include_layout:
            result["layout"] = {
                "page_count": len(pdf.pages),
                "pages": [
                    extract_page_layout(page, page_index=index)
                    for index, page in enumerate(pdf.pages, 1)
                ],
            }
        return result


def select_best_text(
    normal_text: str,
    vertical_text_factory: Callable[[], str],
    min_normal_score: float,
    min_score_delta: float,
) -> dict:
    """Select native text using the same quality rules for pages and documents."""
    normal_quality = score_text_quality(normal_text)
    normal_score = normal_quality["score"]

    selected_text = normal_text
    selected_mode = "normal"
    tried_vertical = False
    vertical_quality = None

    if normal_score < min_normal_score or not normal_text.strip():
        tried_vertical = True
        vertical_text = vertical_text_factory()
        vertical_quality = score_text_quality(vertical_text)
        vertical_score = vertical_quality["score"]
        if vertical_text.strip() and (
            not normal_text.strip() or vertical_score >= normal_score + min_score_delta
        ):
            selected_text = vertical_text
            selected_mode = "vertical"

    if not selected_text.strip():
        raise ValueError("Extracted text is empty after normal/vertical attempts")

    return {
        "text": selected_text,
        "mode": selected_mode,
        "tried_vertical": tried_vertical,
        "normal_quality": normal_quality,
        "vertical_quality": vertical_quality,
    }
