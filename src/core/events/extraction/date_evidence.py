"""Locate printed date evidence without manufacturing coordinates."""
from datetime import date
import re

from core.parsing import (coerce_year, infer_year_month_from_header,
                          infer_year_month_from_text)
from .monthly_header import monthly_title_year_month
from .workflow_header import workflow_year_month
from .parsers.common import _union_bbox
from .parsers.structural_rows import daily_header

_DATE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})(?!\d)")
_RESOLVERS = {
    "text": infer_year_month_from_text,
    "header": infer_year_month_from_header,
    "monthly_title": monthly_title_year_month,
    "ocr_title_calendar": monthly_title_year_month,
    "workflow_header": workflow_year_month,
    "weekday_complete_grid": infer_year_month_from_text,
}


def _anchor(line, words):
    coords = _union_bbox(words)
    keys = ("source_bbox_x0", "source_bbox_y0", "source_bbox_x1", "source_bbox_y1")
    box = [coords.get(k) for k in keys]
    valid = all(v is not None for v in box) and box[2] > box[0] and box[3] > box[1]
    return dict(line_id=line.get("line_id"), text=" ".join(str(w.get("text", "")) for w in words),
                word_indices=[w.get("word_index") for w in words],
                bbox=box if valid else None)


def locate_dates(layout, year, month, source, row_dates, *, continuation=None):
    """Return page period provenance and located daily dates from the same layout."""
    by_word = {w.get("word_index"): w for w in layout.get("words", [])}
    lines = layout.get("lines", [])
    by_line = {l.get("line_id"): l for l in lines}
    daily = []
    for row in row_dates:
        line = by_line.get(row.get("line_id"), {})
        words = [by_word[i] for i in line.get("word_indices", []) if i in by_word]
        # Only left-hand date anchors, not dates in comments or totals.
        if words and all(w.get("x0") is not None for w in words):
            words.sort(key=lambda w: float(w["x0"]))
        if row.get("date_evidence_method") == "complete_weekday_calendar_geometry" and words:
            daily.append({**_anchor(line,[words[0]]), **row, "raw_date": None,
                          "corrected": False, "inferred": True})
            continue
        found = False
        for word in words[:2]:
            match = _DATE.search(str(word.get("text", "")))
            if not match or int(match[1]) != row.get("day"):
                continue
            raw_year = coerce_year(match[3])
            try:
                raw_date = date(raw_year, int(match[2]), int(match[1])).isoformat()
            except (TypeError, ValueError):
                raw_date = None
            daily.append({**_anchor(line, [word]), **row, "raw_date": raw_date,
                          "corrected": bool(raw_date and row.get("date") and raw_date != row["date"])})
            found = True
            break
        if not found:
            for size in range(1, min(3, len(words)) + 1):
                span = words[:size]
                header = daily_header(" ".join(str(w.get("text", "")) for w in span), (year, month))
                if header and header[0] == row.get("day"):
                    daily.append({**_anchor(line, span), **row, "raw_date": None, "corrected": False})
                    break
    anchors = []
    if source == "adjacent_printed_summary" and continuation:
        # Keep split summary words on their actual lines. The preceding title
        # belongs to another frame and stays in the pair proof.
        for witness in continuation["witnesses"][1]:
            for index in witness["indices"]:
                word = by_word[index]
                anchors.append(_anchor(by_line[word["line_id"]], [word]))
    elif year and month and source == "movement_dates":
        anchors = [item for item in daily if item.get("date") and item["date"] == item.get("raw_date")
                   and item["date"].startswith(f"{year:04d}-{month:02d}-")]
    elif year and month and source in _RESOLVERS:
        resolve = _RESOLVERS[source]
        for line in lines:
            words = [by_word[i] for i in line.get("word_indices", []) if i in by_word]
            if resolve(str(line.get("text", ""))) != (year, month):
                continue
            # Prefer the smallest actual span recognized by the same resolver.
            # No line-wide invented geometry if the words do not reproduce it.
            matches = []
            for size in range(1, min(len(words), 12) + 1):
                for start in range(len(words) - size + 1):
                    span = words[start:start + size]
                    if resolve(" ".join(str(w.get("text", "")) for w in span)) == (year, month):
                        matches.append(_anchor(line, span))
                if matches:
                    break
            anchors.extend(matches)
            if anchors:
                break
    return dict(year=year, month=month, source=source, anchors=anchors), daily
