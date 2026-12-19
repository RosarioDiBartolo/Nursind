"""Positive native-layout proof of a punch region without printed values."""

import re

from core.parsing import normalize_text
from .page_relevance import native_layout
from .parsers.column_geometry import inspect_header
from .parsers.explicit_punches import explicit_signals
from .parsers.punch_regions import labelled_region, column_regions
from .parsers.structural_rows import _bbox, probable_daily_prefix, summary_line

_PLACEHOLDER = re.compile(r"[|!_.\-]+")


def _table_end(text):
    """Positive footer/accounting boundaries, applied only after daily rows."""
    text = normalize_text(text).strip(" |!")
    if summary_line(text):
        return True
    if re.search(r"\briepilogo\b", text) and re.search(
            r"\b(?:residuo|ferie|saldo|mensile|annuale|competenze)\b", text):
        return True
    return bool(re.search(r"\bcalcolo\b.*\bgiorno\b.*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}"
                          r".*\d{1,2}[:.,]\d{2}", text))


def empty_punch_region(layout, views, structural, meta):
    """Prove emptiness only across a coherent, contiguous sequence of days.

    Inspect *all* source words in the daily band, not just parsed rows or
    recognizable clocks, so a detached or malformed punch blocks closure.
    """
    if not native_layout(meta) or not layout.get("words"):
        return None
    dated = [(view, structural[id(view)][0]) for view in views if id(view) in structural]
    days = sorted({day for _, day in dated})
    if len(days) < 20 or days != list(range(days[0], days[-1] + 1)):
        return None
    boxes = [_bbox(view) for view, _ in dated]
    if not all(boxes):
        return None
    ordered_days = []
    for _, day in sorted((box[1], day) for box, (_, day) in zip(boxes, dated)):
        if not ordered_days or ordered_days[-1] != day:
            ordered_days.append(day)
    if ordered_days != days:
        return None
    top, bottom = min(b[1] for b in boxes), max(b[3] for b in boxes)
    candidates = []
    for view in views:
        if id(view) in structural:
            continue
        box = _bbox(view)
        if not box:
            continue
        if box[3] > top and probable_daily_prefix(view.text):
            # A visibly date-like row was not recognized; do not close it.
            return None
        header = inspect_header(view)
        if header and header.geometry == "ambiguous" and box[1] < bottom:
            return None
        columns = header.columns if header else ()
        region = labelled_region(view)
        spans = column_regions(columns) if columns else ((region,) if region else ())
        if spans and box[3] <= top:
            candidates.append((view, spans))
        elif spans and box[1] < bottom:
            return None
    if len(candidates) != 1:
        return None
    header, spans = candidates[0]
    # Include the space after the last recognized day: a split/missed final
    # row must not escape inspection. Only a positive summary boundary ends
    # the daily section. An unlabelled footer is not assumed to be harmless.
    top = _bbox(header)[3]
    boundaries = [box[1] for view in views if (box := _bbox(view)) and box[1] >= bottom
                  and _table_end(view.text) and not explicit_signals(view, 1, "")]
    last_row_bottom = bottom
    bottom = min(boundaries) if boundaries else float(layout.get("height") or float("inf"))
    if bottom < last_row_bottom:
        return None
    for word in layout["words"]:
        try:
            x0, y0, x1, y1 = (float(word[k]) for k in ("x0", "y0", "x1", "y1"))
        except (KeyError, TypeError, ValueError):
            return None
        if (y1 > top and y0 < bottom and any(x0 < right and x1 > left for left, right in spans)
                and not _PLACEHOLDER.fullmatch(str(word.get("text", "")).strip())):
            return None
    return {"method": "native_empty_punch_region", "header_line_id": header.line_id,
            "days": days, "regions": [list(span) for span in spans],
            "daily_band": [top, bottom if bottom != float("inf") else max(b[3] for b in boxes)]}
