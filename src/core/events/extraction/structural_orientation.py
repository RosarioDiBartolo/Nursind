"""Require one complete calendar before exposing a derived reading frame."""

from calendar import monthrange
from dataclasses import replace
from datetime import date
import re
from statistics import median
from core.parsing import DOW_BY_WEEKDAY, calendar_dow, infer_year_month_from_text
from core.pipeline.fingerprints import fingerprint
from .parsers.common import iter_preferred_lines
from .parsers.explicit_punches import explicit_signals
from .parsers.structural_rows import summary_regions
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


def _center(word):
    return (word["x0"] + word["x1"]) / 2, (word["y0"] + word["y1"]) / 2


def _printed_grid(rows, year, month):
    """Require a regular OCR day column with matching weekdays and at most one gap."""
    last = monthrange(year, month)[1]
    anchors = {}
    for row in rows:
        if row.printed_date or row.unresolved_reason:
            return
        words = row.line.words
        if not words or not re.fullmatch(r"\d{1,2}", words[0]["text"]):
            continue
        day = row.day
        if (words[0].get("confidence") is None or day in anchors or not 1 <= day <= last
                or int(words[0]["text"]) != day or row.dow != calendar_dow(date(year, month, day))):
            return
        anchors[day] = (*_center(words[0]), row)
    if len(anchors) < last - 1 or 1 not in anchors or last not in anchors:
        return
    left, top, _ = anchors[1]
    pitch = (anchors[last][1] - top) / (last - 1)
    if pitch <= 0 or any(abs(x - left) > pitch / 2 or abs(y - top - (day - 1) * pitch) > pitch / 4
                         for day, (x, y, _) in anchors.items()):
        return
    return anchors, pitch, set(range(1, last + 1)) - anchors.keys()


def _clock_cells(layout, rows):
    """Keep the original source line and ordinal even when the daily row changes."""
    lines = iter_preferred_lines({"layout": {"pages": [layout]}})
    ids = {line.line_id for line in lines}
    parsed = {row.line.line_id for row in rows}
    if not all(ids) or len(ids) != len(lines) or len(parsed) != len(rows) or not parsed <= ids:
        return
    cells = []
    for row in rows:
        for index, event in enumerate(row.events):
            j = event.source_word_start
            if (event.event_pattern not in ("explicit_punches:compact_word", "explicit_punches:compact")
                    or event.normalization_kind or j is None or event.source_word_end not in (None, j)
                    or not 0 <= j < len(event.line.words) or event.line.line_id != row.line.line_id
                    or event.line.words[j].get("confidence") is None):
                return
            cells.append((*_center(event.line.words[j]), event, index))
    isolated = []
    blocked = summary_regions(lines)
    for line in lines:
        if line.line_id in parsed or id(line) in blocked or len(line.words) != 1:
            continue
        word = line.words[0]
        if (word.get("confidence") is not None
                and re.fullmatch(r"[EU]\d\d[:.]\d\d(?:\[\d*\])?", line.text.strip(), re.I)):
            isolated.append((*_center(word), line))
    if len(isolated) >= 2:
        return cells, isolated


def _near_slope(anchors, pitch, points):
    # Fit only the near column. Farther away, the nearest day can be a whole row off.
    slopes = {}
    for x, y, *_ in points:
        a, b, row = min(anchors.values(), key=lambda p: abs(p[1] - y))
        if 2 * pitch < x - a < 7 * pitch and abs(b - y) < .35 * pitch:
            slopes.setdefault(row.day, []).append((b - y) / (x - a))
    if len(slopes) >= 5:
        slope = median(median(values) for values in slopes.values())
        if .015 <= abs(slope) <= .05:
            return slope


def tilted_rows(layout, rows, year, month):
    """Reconcile isolated and misaligned OCR clocks without changing the saved frame."""
    if not year or not month or len(rows) < 27 or not layout or not valid_frame(layout):
        return
    grid = _printed_grid(rows, year, month)
    if not grid:
        return
    anchors, pitch, missing = grid
    clocks = _clock_cells(layout, rows)
    if not clocks:
        return
    cells, isolated = clocks
    slope = _near_slope(anchors, pitch, cells + isolated)
    if slope is None:
        return
    by_day, ordinals, unresolved = {}, {}, []
    moved = recovered = 0
    for x, y, item, *ordinal in cells + isolated:
        a, b, row = min(anchors.values(), key=lambda p: abs(y + slope * (x - p[0]) - p[1]))
        if not 2 * pitch < x - a < 20 * pitch:
            return
        projected = y + slope * (x - a)
        if abs(projected - b) > .2 * pitch:
            # A gap can explain the clock's position, but cannot prove its date.
            if not any(abs(projected - anchors[1][1] - (d - 1) * pitch) < .2 * pitch for d in missing):
                return
            unresolved.append(item.line.line_id if ordinal else item.line_id)
            continue
        target = by_day.setdefault(row.day, [])
        if any(abs(x - px) < pitch for px, _ in target):
            return
        if ordinal:
            moved += item.day != row.day
            event = replace(item, day=row.day, dow=row.dow)
        else:
            events = explicit_signals(item, row.day, row.dow)
            if len(events) != 1 or events[0].source_word_start != 0:
                return
            event = events[0]
            recovered += 1
        target.append((x, event))
        ordinals[(event.line.line_id, event.source_word_start)] = ordinal[0] if ordinal else 0
    if moved < 2 or recovered < 2:
        return
    aligned = [replace(row, events=tuple(e for _, e in sorted(by_day.get(d, []))))
               for d, (_, _, row) in sorted(anchors.items())]
    return aligned, ordinals, dict(slope=slope, moved=moved, recovered=recovered, unresolved=unresolved)
