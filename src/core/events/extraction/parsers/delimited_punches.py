"""Recognize marked punches and wrapped lines in the Ent/Usc–Mens grid."""

from dataclasses import dataclass
import re
from statistics import median

from .column_geometry import _token, inspect_header
from .punch_columns import parse_time
from .structural_rows import _bbox, daily_table_header


_GRID = ("ent1", "usc1", "ent2", "usc2")
_CLOCK = r"\d{1,2},\d{2}"
_MARKED = re.compile(rf"({_CLOCK})[rRmM](?=!|$)")
_JOINED = re.compile(rf"({_CLOCK})[rRmM]!(?:(?:{_CLOCK})?!(?:{_CLOCK})?)?")
_WRAPPED = re.compile(rf"({_CLOCK})[rRmM]?")
MARKER = "delimited_punch_marker"
CONTINUATION = "delimited_punch_continuation"


def wrapped_shape(words):
    return (bool(words and _WRAPPED.fullmatch(words[0]["text"]))
            and sum(w["text"] == "!" for w in words) >= 3)


def target_pattern(text):
    return bool(_MARKED.match(text))


def grid_labels(words):
    """Require the printed punch labels and distinct right-hand headings."""
    meaningful = [w for w in words if _token(w)]
    names = [_token(w) for w in meaningful]
    return next((meaningful[i:i+7] for i in range(len(names)-6)
                 if tuple(names[i:i+4]) == _GRID
                 and names[i+4] in {"mens", "mensa"}
                 and names[i+5] in {"calc", "calcolo"}
                 and names[i+6] in {"cont", "contabilita"}), ())


@dataclass(frozen=True)
class Grid:
    centers: tuple[float, ...]
    pitch: float
    mensa: float
    accounting: float

    @classmethod
    def from_header(cls, labels, header):
        if not labels or not header or header.geometry != "observed":
            return None
        punches = tuple(label.word for label in header.labels if label.direction)
        if punches != tuple(labels[:4]):
            return None
        centers = tuple((float(w["x0"]) + float(w["x1"])) / 2 for w in punches)
        pitches = [b-a for a,b in zip(centers, centers[1:])]
        pitch = median(pitches)
        mensa, accounting, cont = (float(w["x0"]) for w in labels[4:])
        if (pitch <= 0 or any(not .75*pitch <= distance <= 1.25*pitch for distance in pitches)
                or not .4*pitch <= mensa-centers[-1] <= 1.1*pitch
                or not .7*pitch <= accounting-mensa <= 1.3*pitch
                or not mensa < float(labels[4]["x1"]) <= accounting
                or not accounting < float(labels[5]["x1"]) <= cont
                or not cont < float(labels[6]["x1"])):
            return None
        return cls(centers, pitch, mensa, accounting)

    def slot(self, x0, x1):
        center = (x0+x1)/2
        slot = min(range(4), key=lambda i: abs(self.centers[i]-center))
        anchor = self.centers[slot]
        separation = min(abs(anchor-x) for x in self.centers if x != anchor)
        if abs(anchor-center) < .48*separation and x1 <= self.mensa + .1*self.pitch:
            return slot
        return None

    def plausible(self, x0):
        return self.centers[0] - .65*self.pitch <= x0 < self.mensa

    def mensa_bar(self, x):
        return abs(x-self.mensa) <= .24*self.pitch

    def accounting_bar(self, x):
        return self.accounting-.32*self.pitch <= x <= self.accounting+.1*self.pitch


@dataclass(frozen=True)
class Reading:
    index: int
    slot: int | None
    clock: str | None
    normalization: str
    reason: str | None = None


@dataclass(frozen=True)
class LineReadings:
    punches: tuple[Reading, ...]
    parent: tuple | None = None


def _reading(index, word, grid, normalization):
    raw = word["text"]
    x0, x1 = float(word["x0"]), float(word["x1"])
    if x1 <= x0 or float(word["y1"]) <= float(word["y0"]):
        return Reading(index, None, None, normalization, "delimited_punch_unproven_geometry")
    marked = _MARKED.match(raw)
    match = marked or _WRAPPED.fullmatch(raw)
    if not match:
        return Reading(index, None, None, normalization, "delimited_punch_unproven_clock")
    clock = parse_time(match[1])
    end = x0 + (x1-x0)*match.end()/len(raw)
    slot = grid.slot(x0, end)
    if marked and match.end() < len(raw):
        if (slot != 3 or not _JOINED.fullmatch(raw) or not grid.mensa_bar(end)
                or (raw.count("!") > 1 and not grid.accounting_bar(
                    x0 + (x1-x0)*raw.rindex("!")/len(raw)))):
            return Reading(index, None, None, normalization, "delimited_punch_unproven_boundary")
    if slot is None or clock is None:
        return Reading(index, None, None, normalization, "delimited_punch_unproven_clock")
    return Reading(index, slot, clock[0], normalization)


def _wrapped(line, words, grid, preceding, pitch):
    if not words or not grid.plausible(float(words[0][1]["x0"])):
        return None
    if not wrapped_shape([w for _, w in words]):
        return None
    separators = [float(w["x0"]) for _, w in words if w["text"] == "!"]
    left = [(i, w) for i, w in words
            if float(w["x0"]) < grid.mensa-.1*grid.pitch
            and not (w["text"] == "!" and grid.mensa_bar(float(w["x0"])))]
    readings = tuple(_reading(i, w, grid, CONTINUATION) for i, w in left)
    box = _bbox(line)
    parent_box = _bbox(preceding[0]) if preceding else None
    if not (box and parent_box and pitch and 0 < box[1]-parent_box[1] <= 1.6*pitch
            and box[1] >= parent_box[3]-.2*(parent_box[3]-parent_box[1])
            and parent_box[0] < grid.centers[0]-.65*grid.pitch):
        reason = "delimited_continuation_unproven_date"
    elif not (any(grid.mensa_bar(x) for x in separators) or
              any(r.slot == 3 and left[j][1]["text"].endswith("!")
                  for j, r in enumerate(readings))) or not any(grid.accounting_bar(x) for x in separators):
        reason = "delimited_continuation_unproven_boundary"
    elif any(r.reason for r in readings) or len({r.slot for r in readings}) != len(readings):
        reason = "delimited_continuation_unproven_slots"
    else:
        return LineReadings(readings, preceding)
    return LineReadings(tuple(Reading(i, None, None, CONTINUATION, reason) for i,_ in left))


def scan(lines, daily, summaries):
    """Read page-local shapes without modifying tokens or guessing a column/date."""
    if not any(target_pattern(w["text"]) or w["text"] == "!" for line in lines for w in line.words):
        return {}
    boxes = [_bbox(line) for line in lines]
    positions = [box[1] for box in boxes if box]
    gaps = [b-a for a,b in zip(positions, positions[1:]) if b > a]
    pitch = median(gaps) if gaps else None
    results = {}
    grid = preceding = None
    labels = ()
    for line in lines:
        key = id(line)
        if key in summaries:
            grid = preceding = None
            labels = ()
            continue
        header = inspect_header(line)
        if header or daily_table_header(line.text):
            labels = grid_labels(sorted(line.words, key=lambda w: float(w["x0"])))
            grid = Grid.from_header(labels, header)
            preceding = None
            continue
        if not labels:
            continue
        words = sorted(enumerate(line.words), key=lambda item: float(item[1]["x0"]))
        if grid is None:
            # Preserve the token when header geometry cannot prove its direction.
            left, right = float(labels[0]["x0"]), float(labels[4]["x0"])
            possible = [i for i, w in words if left <= float(w["x0"]) <= right and
                        (target_pattern(w["text"]) if key in daily else _WRAPPED.fullmatch(w["text"]))]
            if possible and (key in daily or wrapped_shape([w for _, w in words])):
                results[key] = LineReadings(tuple(
                    Reading(i, None, None, MARKER, "delimited_punch_unproven_geometry") for i in possible))
            continue
        if key in daily:
            punches = tuple(_reading(i, w, grid, MARKER) for i, w in words
                            if grid.plausible(float(w["x0"])) and _MARKED.match(w["text"]))
            if punches:
                results[key] = LineReadings(punches)
            preceding = (line, *daily[key])
        else:
            wrapped = _wrapped(line, words, grid, preceding, pitch)
            if wrapped and wrapped.punches:
                results[key] = wrapped
            preceding = None
    return results
