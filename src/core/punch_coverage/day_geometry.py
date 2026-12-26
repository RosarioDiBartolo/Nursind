"""Day evidence from physical bands, independent of parser rows, dates and events."""

from dataclasses import dataclass, replace
from datetime import date
import re
from statistics import median

from core.punch_coverage.inventory import DATE

WEEK = ("lu", "ma", "me", "gi", "ve", "sa", "do")
WEEKDAY = re.compile(r"(?:lu[n]?|ma[r]?|me[r]?|gi[o]?|ve[n]?|sa[b]?|do[m]?)\*?", re.I)


@dataclass(frozen=True)
class Anchor:
    day: int
    weekday: int
    box: tuple
    indices: tuple
    full: str | None = None

    @property
    def center(self):
        return (self.box[1] + self.box[3]) / 2


def _center(word):
    return (word["box"][1] + word["box"][3]) / 2


def _height(word):
    return word["box"][3] - word["box"][1]


def _physical_lines(words):
    rows = []
    for word in sorted((w for w in words if w["box"]), key=_center):
        if not rows or _center(word) - _center(rows[-1][0]) > 0.5 * min(
            _height(word), _height(rows[-1][0])
        ):
            rows.append([])
        rows[-1].append(word)
    for row in rows:
        row.sort(key=lambda w: w["box"][0])
    return rows


def _reliable(word):
    score = word.get("confidence")
    return score is None or isinstance(score, (int, float)) and score >= 65


def _anchor(row):
    """One explicit date or day/weekday pair at the left of an observed band."""
    if not row or row[0]["box"][0] > 0.27 or not _reliable(row[0]):
        return None
    first = row[0]
    text = first["text"].strip()
    full = DATE.fullmatch(text)
    if full and len(full[3]) == 4:
        try:
            d = date(int(full[3]), int(full[2]), int(full[1]))
        except ValueError:
            return None
        return Anchor(d.day, d.weekday(), first["box"], (first["word_index"],), d.isoformat())
    if len(row) < 2 or not re.fullmatch(r"\d{1,2}", text) or not 1 <= int(text) <= 31:
        return None
    second = row[1]
    weekday = second["text"].lower().strip()
    if (
        not _reliable(second)
        or not WEEKDAY.fullmatch(weekday)
        or second["box"][0] - first["box"][2] > 0.05
    ):
        return None
    # Keep the entire date lane (day and weekday), not just the day digits.
    a, b = first["box"], second["box"]
    lane = (min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3]))
    return Anchor(
        int(text),
        WEEK.index(weekday[:2]),
        lane,
        (first["word_index"], second["word_index"]),
    )


def _consecutive(a, b):
    return (
        a
        and b
        and b.day == a.day + 1
        and b.weekday == (a.weekday + 1) % 7
        and abs(a.box[0] - b.box[0]) < 0.01
        and (not a.full or not b.full or a.full[:7] == b.full[:7])
    )


def _aligned(group, previous):
    """Require two distinct aligned punch positions, not just two clock strings."""
    matches = []
    for current in group:
        for parent in previous:
            if (
                parent.direction == current.direction
                and abs(parent.bbox[0] - current.bbox[0]) < 0.012
            ):
                matches.append(current)
                break
    return (
        len(matches) >= 2
        and len(matches) == len(group)
        and len({e.word_indices for e in matches}) >= 2
        and max(e.bbox[0] for e in matches) - min(e.bbox[0] for e in matches) > 0.02
    )


def _clear_lane(gray, anchor, middle):
    """Veto carry when a date could have been lost by OCR, including unrecognized ink."""
    if gray is None:
        return False
    h, w = gray.shape
    x, y, r, b = anchor.box
    offset = middle - anchor.center
    left, right = round(x * w), round(r * w)
    before = gray[round(y * h) : round(b * h), left:right]
    between = gray[round((y + offset) * h) : round((b + offset) * h), left:right]
    return bool(
        before.size and between.size and (before < 170).sum() >= 4 and (between < 190).sum() == 0
    )


def date_evidence(words, items, gray):
    """Return new observations and count of physical day anchors. Never fill month or year."""
    rows = _physical_lines(words)
    anchors = [_anchor(row) for row in rows]
    positions = {w["word_index"]: i for i, row in enumerate(rows) for w in row}
    assignments = {}
    groups = [[] for _ in rows]
    for item in items:
        if item.kind == "clock" and item.bbox and item.role == "punch" and item.direction:
            groups[positions[item.word_indices[0]]].append(item)
    for i, a in enumerate(anchors):
        if a:
            assignments[i] = (a, "printed_date" if a.full else "printed_weekday", None)
    # Estimate row spacing only on neighboring, consecutive, printed days.
    distances = [b.center - a.center for a, b in zip(anchors, anchors[1:]) if _consecutive(a, b)]
    if len(distances) >= 2:
        pitch = median(distances)
        for i in range(1, len(rows) - 1):
            a, b = anchors[i - 1], anchors[i + 1]
            if anchors[i] or not _consecutive(a, b) or not _aligned(groups[i], groups[i - 1]):
                continue
            mid = median(_center(w) for w in rows[i])
            if not all(
                0.75 * pitch < gap < 1.25 * pitch for gap in (mid - a.center, b.center - mid)
            ):
                continue
            if rows[i][0]["box"][0] <= max(a.box[2], b.box[2]) or not _clear_lane(gray, a, mid):
                continue
            assignments[i] = (a, "bounded_continuation", b)
    output = []
    for item in items:
        i = positions.get(item.word_indices[0])
        if i in assignments:
            a, basis, following = assignments[i]
            if not following or item in groups[i]:
                item = replace(
                    item,
                    day=a.day,
                    date=a.full,
                    day_basis=basis,
                    day_word_indices=a.indices,
                    day_bbox=a.box,
                    next_day_indices=following.indices if following else (),
                    next_day_bbox=following.box if following else None,
                )
        output.append(item)
    return output, sum(a is not None for a in anchors)
