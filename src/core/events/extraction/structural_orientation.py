"""Require one complete calendar before exposing a derived reading frame."""

from calendar import monthrange
from datetime import date
import re
from core.parsing import DOW_BY_WEEKDAY, calendar_dow, infer_year_month_from_text
from core.pipeline.fingerprints import fingerprint
from .parsers.common import iter_preferred_lines
from .parsers.punch_regions import centered_punch_region
from .parsers.punch_columns import parse_time
from .saved_frame import valid_frame, turn


def _numbered_rows(lines):
    """Measure literal geometry independently of parser repairs and header classification."""
    for line in lines:
        words = sorted(line.words, key=lambda w: w["x0"])
        if len(words) < 2:
            continue
        day, dow = words[0]["text"], words[1]["text"].upper()
        if day.isdecimal() and len(day) <= 2 and dow in DOW_BY_WEEKDAY:
            yield line, int(day), dow, words


def _structure(layout):
    lines = list(iter_preferred_lines({"layout": {"pages": [layout]}}))
    headers = [(line, area) for line in lines if (area := centered_punch_region(line))]
    result = dict(lines=len(lines), rows=0, eligible=False, reason="header")
    if len(headers) != 1:
        return result
    header, area = headers[0]
    rows = list(_numbered_rows(lines))
    result.update(rows=len(rows))
    top = min(w["y0"] for w in header.words)
    periods = {
        period
        for line in lines[:12]
        if line.words
        and max(w["y1"] for w in line.words) <= top
        and all(period := infer_year_month_from_text(line.text))
    }
    result.update(header=header.line_id, area=area, reason="period")
    if len(periods) != 1:
        return result
    year, month = periods.pop()
    result.update(period=[year, month], reason="calendar")
    if [r[1] for r in rows] != list(range(1, monthrange(year, month)[1] + 1)):
        return result
    bottom = max(w["y1"] for w in header.words)
    for line, day, dow, words in rows:
        if words[0]["text"] != str(day) or dow != calendar_dow(date(year, month, day)):
            return result
        if not (bottom <= words[0]["y0"] and words[0]["x1"] <= words[1]["x0"] < area[0]):
            return dict(result, reason="alignment")
        bottom = words[0]["y1"]
    return dict(result, eligible=True, reason="aligned_calendar", observations=rows)


def orientation(layout):
    words = layout.get("words") or []
    if not words or not all(isinstance(w, dict) for w in words):
        return None
    titles = {str(w.get("text")).lower() for w in words}
    centered = {"giorno", "timbrature", "orario", "lavoro"} <= titles
    if (
        not centered
        and sum(
            bool(re.match(r"^[EU]\s*\d{1,2}[:.]\d{2}", str(w.get("text")), re.I)) for w in words
        )
        < 3
    ):
        return None
    if not valid_frame(layout):
        return dict(status="HOLD", reason="invalid_frame")
    if not centered:
        clocks = [w for w in words if re.match(r"^[EU]\s*\d{1,2}[:.]\d{2}", w["text"], re.I)]
        if all(w["y1"] - w["y0"] > w["x1"] - w["x0"] for w in clocks):
            return dict(
                status="HOLD",
                reason="sideways_without_calendar",
                indices=[w["word_index"] for w in clocks],
            )
        return None
    winners = []
    for delta in (0, 90, 180, 270):
        candidate = turn(layout, delta)
        proof = _structure(candidate)
        if proof["eligible"]:
            winners.append((delta, candidate, proof))
    if len(winners) != 1:
        return dict(status="HOLD", reason="no_unique_calendar")
    delta, candidate, proof = winners[0]
    restored = turn(candidate, (-delta) % 360)
    if any(
        a["word_index"] != b["word_index"]
        or a["text"] != b["text"]
        or any(abs(a[k] - b[k]) > 1e-8 for k in ("x0", "y0", "x1", "y1"))
        for a, b in zip(words, restored["words"], strict=True)
    ):
        return dict(status="HOLD", reason="roundtrip")
    left, right = proof["area"]
    rows = []
    for line, day, _, cells in proof.pop("observations"):
        inside = [w for w in cells if left <= w["x0"] < w["x1"] <= right]
        rows.append(
            dict(
                date=date(*proof["period"], day).isoformat(),
                day_indices=[w["word_index"] for w in cells[:2]],
                indices=[w["word_index"] for w in inside],
                unsigned=[
                    w["word_index"] for w in inside if parse_time(w["text"].removesuffix("*"))
                ],
                boundary=[w["word_index"] for w in cells if w["x0"] < right < w["x1"]],
            )
        )
    return dict(
        status="derived" if delta else "unchanged",
        delta_ccw=delta,
        parent=fingerprint(layout),
        frame=fingerprint(candidate),
        period=proof["period"],
        region=proof["area"],
        rotation_ccw=candidate.get("rotation_ccw") or 0,
        width=candidate["width"],
        height=candidate["height"],
        direction=None,
        rows=rows,
    )
