"""Position-first evidence for an unlinked movement, with explicit controls on the same page."""

from collections import Counter
from datetime import date
import re
from typing import NamedTuple

from core.pipeline.fingerprints import fingerprint
from core.semantic.gap_diagnostics import inferred
from core.workspace.medium_compare.alignment import _inside, _rotate

_DATE = re.compile(r"([0-9]{2})([/.-])([0-9]{2})\2([0-9]{4})")
_TIME = re.compile(r"([01]?[0-9]|2[0-4])[:.,]([0-5][0-9])")
_DIRECTION = {"ENTRATA": "E", "USCITA": "U"}


class _Word(NamedTuple):
    index: int
    text: str
    box: tuple
    x: float
    y: float


def _words(layout):
    if layout.get("rotation_ccw", 0) != 0:
        raise ValueError("movement_orientation")
    result = {}
    for item in layout["words"]:
        index = item["word_index"]
        x, y = item["x0"] / layout["width"], item["y0"] / layout["height"]
        u, v = item["x1"] / layout["width"], item["y1"] / layout["height"]
        box = _rotate((x, y, u, v), 0)
        if box is None or index in result:
            raise ValueError("movement_geometry")
        result[index] = _Word(index, item["text"].strip().upper(), box, (x + u) / 2, (y + v) / 2)
    return result


def _pair(a, b):
    return _inside(a, b) and _inside(b, a)


def _matches(words, box):
    return [w for w in words if _pair(w.box, box)]


def _inline(clock, direction):
    return abs(direction.y - clock.y) < .005 and 0 < direction.x - clock.x < .080


def _below(clock, direction):
    return .007 < direction.y - clock.y < .020 and abs(direction.x - clock.x) < .070


def _clock(word):
    match = _TIME.fullmatch(word.text)
    if match and (match[1] != "24" or match[2] == "00"):
        return match[1].zfill(2) + ":" + match[2]
    return None


def _printed(day):
    match = _DATE.fullmatch(day.text)
    return date(int(match[4]), int(match[3]), int(match[1]))


def _value(fields):
    day, clock, marker = fields
    printed = _printed(day)
    return printed.isoformat(), _DIRECTION[marker.text], _clock(clock)


def _context(words, day):
    """Report nearby chronology as a caution. Never use another line to supply a date."""
    target = _printed(day)
    column = []
    for word in words:
        if word != day and abs(word.x - day.x) < .015 and _DATE.fullmatch(word.text):
            try:
                column.append((word.y - day.y, _printed(word)))
            except ValueError:
                continue
    before = max((x for x in column if x[0] < 0), default=None)
    after = min((x for x in column if x[0] > 0), default=None)
    return dict(other_year_matches=sum(d.year == target.year for _, d in column),
                other_month_matches=sum((d.year, d.month) == (target.year, target.month) for _, d in column),
                previous_days=(target - before[1]).days if before else None,
                next_days=(after[1] - target).days if after else None)


def _has_inline(words):
    directions = [w for w in words if w.text in _DIRECTION]
    return any(_inline(c, d) for c in words if _clock(c) for d in directions)


def _row(words, anchor, inline):
    dates = [w for w in words if w.x < anchor.x and abs(w.y - anchor.y) < .005 and _DATE.fullmatch(w.text)]
    if len(dates) != 1:
        return "date"
    clocks = [w for w in _matches(words, anchor.box) if abs(w.y - anchor.y) < .005 and _clock(w)]
    if len(clocks) != 1:
        return "clock"
    clock, = clocks
    rule = _inline if inline else _below
    markers = [w for w in words if w.text in _DIRECTION and rule(clock, w)]
    if len(markers) != 1:
        return "direction"
    marker, = markers
    if not inline:
        rivals = [w for w in words if _below(w, marker) and (_clock(w) or re.fullmatch(r"[0-9]{3,4}", w.text))]
        if rivals != [clock]:
            return "direction_rivals"
    fields = dates[0], clock, marker
    if any(sum(abs(t.x - w.x) < .015 and abs(t.y - w.y) < .0055 for t in words) != 1 for w in fields):
        return "neighbor"
    try:
        return _value(fields), fields
    except ValueError:
        return "invalid_date"


def _binding(old, new, left, right, boxes):
    for h, m in zip(left, right, strict=True):
        if _matches(old, m.box) != [h] or _matches(new, h.box) != [m]:
            return None, "geometry"
    h, m = left[1], right[1]
    first = [i for i, b in boxes.items() if _pair(b, h.box)]
    second = [i for i, b in boxes.items() if _pair(b, m.box)]
    if len(first) != 1 or first != second:
        return None, "observation_position"
    box = boxes[first[0]]
    if _matches(old, box) != [h] or _matches(new, box) != [m]:
        return None, "observation_rivals"
    return first[0], None


class MovementEvidence:
    """Compare explicit rows. An inline form cannot borrow the marker on its next line."""

    def __init__(self, historical, medium, ready, entities, observations, links):
        self.old = _words(historical)
        self.new = _words(medium)
        self.revision = fingerprint(historical)
        self.ready, self.entities, self.observations = ready, entities, observations
        self.links, self.linked = links, set(links.values())
        self.counts = Counter(ready.values())
        self.boxes = {i: box for i, obs in enumerate(observations) if (box := _rotate(obs.get("bbox"), 0))}
        self.inline = _has_inline(self.new.values())
        self.same_form = self.inline == _has_inline(self.old.values())

    def evaluate(self, eid):
        if not self.same_form:
            return dict(reason="form_changed")
        item = self.entities[eid]
        anchor = item.get("anchor") or {}
        indices = anchor.get("word_indices") or []
        if (len(indices) != 1 or indices[0] not in self.old or anchor.get("layout_revision") != self.revision
                or item["provenance"]["origin"] != "parser"):
            return dict(reason="unbound_anchor")
        start = self.old[indices[0]]
        old, new = self.old.values(), self.new.values()
        left = _row(old, start, self.inline)
        if isinstance(left, str):
            return dict(reason="historical_" + left)
        right = _row(new, start, self.inline)
        if isinstance(right, str):
            return dict(reason="medium_" + right)
        original, h = left
        alternative, m = right
        if original != self.ready[eid] or start != h[1] or inferred(item):
            return dict(reason="historical_value")
        i, error = _binding(old, new, h, m, self.boxes)
        if error:
            return dict(reason=error)
        obs = self.observations[i]
        if (obs.get("date"), obs.get("direction"), obs.get("time")) != alternative:
            return dict(reason="observation_value")
        other = self.links.get(i)
        if not other or self.ready[other] != alternative or self.counts[alternative] != 1:
            return dict(reason="observation_link")
        if any(start.index in ((v.get("anchor") or {}).get("word_indices") or [])
               for key, v in self.entities.items() if key not in (eid, other)):
            return dict(reason="anchor_collision")
        if other == eid:
            return dict(reason="control")
        existing = self.entities[other].get("anchor") or {}
        if (existing.get("method") not in (None, "none") or any(existing.get(k) for k in
                ("layout_revision", "word_indices", "boxes", "point", "line_ids"))):
            return dict(reason="existing_anchor")
        if (self.entities[other]["provenance"]["origin"] != "ai_integration" or inferred(self.entities[other])
                or self.counts[original] != 1 or eid in self.linked or original[1] != alternative[1]):
            return dict(reason="ambiguous_alternative")
        return dict(reason="alternative", other=other, observation=i + 1,
                    observation_sha256=fingerprint(obs), historical=[t.index for t in h],
                    medium=[t.index for t in m], context=_context(new, m[0]),
                    year_changed=original[0][:4] != alternative[0][:4], date_changed=original[0] != alternative[0],
                    clock_changed=original[2] != alternative[2])
