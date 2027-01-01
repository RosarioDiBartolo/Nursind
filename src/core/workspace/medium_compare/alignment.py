"""Position-only matching. Values are compared after both links are unique."""

from collections import Counter
from datetime import date, timedelta
from math import isfinite
import re

_CLOCK = re.compile(r"(?<![\d:])([01]?\d|2[0-4])[:.,]([0-5]\d)(?![\d:])")


def event_value(event):
    clock = event["event_time_hhmm"]
    printed = date.fromisoformat(event["event_ts"][:10]) - timedelta(days=int(clock == "24:00"))
    return printed.isoformat(), event["event_kind"], clock


def _rotate(box, rotation):
    if not isinstance(box, (list, tuple)) or len(box) != 4:
        return None
    if not all(isinstance(v, (int, float)) and isfinite(v) for v in box):
        return None
    x, y, u, v = box
    if not (0 <= x < u <= 1 and 0 <= y < v <= 1):
        return None
    return {
        0: (x, y, u, v),
        90: (y, 1 - u, v, 1 - x),
        180: (1 - u, 1 - v, 1 - x, 1 - y),
        270: (1 - v, x, 1 - y, u),
    }[rotation]


def _inside(a, b):
    return a[0] <= (b[0] + b[2]) / 2 <= a[2] and a[1] <= (b[1] + b[3]) / 2 <= a[3]


def _unique(edges):
    left = Counter(i for i, _ in edges)
    right = Counter(j for _, j in edges)
    return {i: j for i, j in edges if left[i] == right[j] == 1}


def active_links(observations, ready):
    edges = []
    for index, obs in enumerate(observations):
        for eid, (day, direction, clock) in ready.items():
            if obs.get("time") != clock or obs.get("direction") != direction:
                continue
            if obs.get("date"):
                same_day = obs["date"] == day
            else:
                same_day = str(obs.get("day") or "").zfill(2) == day[-2:]
            if same_day:
                edges.append((index, eid))
    return _unique(edges)


def _words(layout):
    width, height = layout["width"], layout["height"]
    seen = set()
    for word in layout["words"]:
        index = word["word_index"]
        if index in seen:
            raise ValueError("duplicate_word_index")
        seen.add(index)
        text = word["text"].upper()
        stamps = list(_CLOCK.finditer(text))
        if len(stamps) != 1:
            continue
        stamp = stamps[0]
        hour, minute = stamp.groups()
        if hour == "24" and minute != "00":
            continue
        prefix = re.search(r"(?:^|[^A-Z])([EU])\s*$", text[:stamp.start()])
        suffix = re.match(r"\s*([EU])(?:$|[^A-Z])", text[stamp.end():])
        markers = {x[1] for x in (prefix, suffix) if x}
        direction = next(iter(markers)) if len(markers) == 1 else None
        box = (word["x0"] / width, word["y0"] / height, word["x1"] / width, word["y1"] / height)
        yield index, (f"{int(hour):02d}:{minute}", direction, box, len(markers) > 1)


def locate(observations, layout):
    """Ambiguity is a separate outcome, never resolved from matching minutes."""
    words = dict(_words(layout))
    edges = []
    for index, obs in enumerate(observations):
        box = _rotate(obs.get("bbox"), layout.get("rotation_ccw", 0))
        if box:
            edges.extend(
                (index, wi) for wi, (_, _, other, _) in words.items()
                if _inside(box, other) and _inside(other, box)
            )
    links = _unique(edges)
    located = {}
    for index, wi in links.items():
        stamp, direction, box, ambiguous = words[wi]
        located[index] = dict(
            word_index=wi, box=box, clock=stamp, direction=direction,
            conflicting_markers=ambiguous,
            same_time=stamp == observations[index]["time"],
            direction_conflict=bool(direction and direction != observations[index].get("direction")),
        )
    return located, {i for i, _ in edges} - set(links)
