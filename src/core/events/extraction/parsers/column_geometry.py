"""Validate printed punch-column geometry without changing source word boxes."""

from dataclasses import dataclass, replace
from statistics import median
import re

from .structural_rows import daily_header
from .printed_day_lanes import table_body


_LABEL = re.compile(r"(ent(?:r(?:ata)?)?|ingresso|usc(?:ita)?|[eu])([0-9]+|i|l)?[abcd]?$")
_ACCOUNT = re.compile(r"(tot(?:ale|ali)?|saldo|ore|durata|straord(?:inario)?|mensa|debito|credito|assenza|giustificativi|orario|turno|anomalie)$")
_ALIASES = {"eont1": "ent1", "entwl": "ent1", "entel": "ent1", "entt": "ent1",
            "user": "usc1", "userl": "usc1", "use2": "usc2", "usce2": "usc2", "use72": "usc2"}


def _token(word):
    return re.sub(r"[^a-z0-9]", "", str(word.get("text", "")).lower())


@dataclass(frozen=True)
class ColumnLabel:
    word: dict
    center: float
    direction: str | None
    number: str | None
    inferred: bool = False

    @property
    def width(self):
        return float(self.word["x1"]) - float(self.word["x0"])


@dataclass(frozen=True)
class ColumnHeader:
    labels: tuple[ColumnLabel, ...]
    geometry: str

    @property
    def columns(self):
        if self.geometry == "ambiguous":
            return ()
        return tuple(sorted((label.center, label.direction, label.number) for label in self.labels))


def _exit_two(words):
    """Only the split second exit in a physically numbered three-pair prefix."""
    if [str(w["text"]).casefold() for w in words[3:12]] != [
            "ent", "1", "usc1", "ent", "2", "lsc", "2", "ent", "3"]:
        return False
    if any(a["x1"] > b["x0"] for a, b in zip(words[3:11], words[4:12])):
        return False
    anchors = [float(words[i]["x0"]) for i in (3, 5, 6, 8, 10)]
    pitch = (anchors[-1] - anchors[0]) / 4
    return pitch > 0 and all(.8*pitch <= b-a <= 1.2*pitch for a,b in zip(anchors, anchors[1:]))


def body_lines(lines):
    return {id(lines[i]) for i in table_body(lines)}


def _labels(line, weekday_context=False, *, body=False):
    if daily_header(line.text):
        return ()
    result = []
    words = sorted(line.words, key=lambda w: float(w["x0"]))
    i = 0
    while i < len(words):
        word = words[i]
        # A printed event is not a numbered column label.
        if re.match(r"^[EU]\d{1,2}[:.,]\d{2}|^[EU]\d{3,4}(?:\[|-)",
                    str(word.get("text", "")).strip(), re.I):
            i += 1
            continue
        if body and re.match(r"^[EU]\d{4}", str(word.get("text", "")).strip(), re.I):
            i += 1
            continue
        token = _ALIASES.get(_token(word), _token(word))
        if weekday_context and i == 8 and _exit_two(words):
            token = "usc"
        match = _LABEL.fullmatch(token)
        center = (float(word["x0"]) + float(word["x1"])) / 2
        if match and (len(match[1]) > 1 or match[2]):
            number = match[2]
            if not number and i + 1 < len(words) and re.fullmatch(r"\d+|[il]", _token(words[i + 1])):
                number = _token(words[i + 1])
                i += 1
            direction = "U" if match[1].startswith("u") else "E"
            result.append(ColumnLabel(word, center, direction, number))
        elif _ACCOUNT.fullmatch(token):
            result.append(ColumnLabel(word, center, None, None))
        i += 1
    return tuple(result) if {label.direction for label in result} >= {"E", "U"} else ()


def _overlap(a, b):
    return min(float(a.word["x1"]), float(b.word["x1"])) - max(float(a.word["x0"]), float(b.word["x0"]))


def _collapsed(labels):
    punches = [label for label in labels if label.direction]
    gaps = [float(b.word["x0"]) - float(a.word["x0"]) for a, b in zip(punches, punches[1:])]
    pitch = median(gaps) if len(gaps) >= 2 else 0
    return (len({label.center for label in labels}) != len(labels)
            or any(label.width <= 0 for label in labels)
            or any(b.center <= a.center or (_overlap(a, b) > 0 and
                    b.center - a.center < max(.25 * pitch, .5 * min(a.width, b.width)))
                   for a, b in zip(punches, punches[1:])))


def _repair(labels):
    punches = [label for label in labels if label.direction]
    # Only a complete, explicitly numbered grid with three or more intact
    # anchors supports interpolation/extrapolation of a single oversized box.
    if len(punches) < 4 or len(punches) % 2 or any(
        (label.direction, (label.number or "").replace("i", "1").replace("l", "1"))
        != ("U" if i % 2 else "E", str(i // 2 + 1))
        for i, label in enumerate(punches)
    ):
        return None
    left = [float(label.word["x0"]) for label in punches]
    pitch = median(b - a for a, b in zip(left, left[1:]))
    if pitch <= 0 or any(not .65 * pitch <= b - a <= 1.35 * pitch for a, b in zip(left, left[1:])):
        return None
    bad = [i for i, label in enumerate(punches) if label.width > 1.3 * pitch]
    if len(bad) != 1:
        return None
    i = bad[0]
    damaged = punches[i]
    if not any(_overlap(damaged, other) > 0 for other in punches if other is not damaged):
        return None
    good = [(j, label) for j, label in enumerate(punches) if j != i]
    if any(not .15 * pitch <= label.width <= .95 * pitch for _, label in good):
        return None
    spacing = median((b.center - a.center) / (k - j) for (j, a), (k, b) in zip(good, good[1:]))
    if not .75 * pitch <= spacing <= 1.25 * pitch:
        return None
    start = median(label.center - j * spacing for j, label in good)
    if any(abs(label.center - (start + j * spacing)) > .15 * spacing for j, label in good):
        return None
    center = start + i * spacing
    if not left[i] <= center <= float(damaged.word["x1"]):
        return None
    # Keep the source bounding box intact; only the semantic grid is repaired.
    repaired = tuple(replace(label, center=center, inferred=True) if label is damaged else label for label in labels)
    centers = [label.center for label in repaired if label.direction]
    if any(b - a < .65 * spacing for a, b in zip(centers, centers[1:])):
        return None
    if len({label.center for label in repaired}) != len(repaired):
        return None
    return repaired


def inspect_header(line, *, weekday_context=False, body=()):
    """Return semantic labels and observed/reconstructed/ambiguous geometry."""
    if id(line) in body:
        labels = _labels(line, body=True)
    else:
        labels = _labels(line, True) if weekday_context else _labels(line)
    if not labels:
        return None
    if not _collapsed(labels):
        return ColumnHeader(labels, "observed")
    repaired = _repair(labels)
    return ColumnHeader(repaired, "reconstructed") if repaired else ColumnHeader(labels, "ambiguous")


def calendar_header(lines, proof):
    if proof:
        return inspect_header(lines[proof["header_index"]], weekday_context=bool(proof.get("interpretations")))
    return None


def punch_bands(header):
    """Independent physical region for auditing clocks rejected by slot matching.

    Midpoint boundaries preserve accounting columns. Ambiguous headers support
    only the raw punch-label extent (never a direction).
    """
    if not header:
        return ()
    if header.geometry == "ambiguous":
        punches = [label for label in header.labels if label.direction]
        left = min(float(label.word["x0"]) for label in punches)
        right = max(float(label.word["x1"]) for label in punches)
        for label in header.labels:
            if not label.direction and left < label.center < right:
                return ()
        return ((left, right),)
    columns = header.columns
    bands = []
    for i, (center, direction, _) in enumerate(columns):
        if not direction:
            continue
        previous = columns[i - 1] if i else None
        following = columns[i + 1] if i + 1 < len(columns) else None
        # A distant accounting header cannot prove that the intervening
        # unlabelled columns are punches. Cap each outer band at the local
        # spacing while still covering the midpoint between adjacent punches.
        radius = min(abs(center - other[0]) for other in (previous, following) if other) / 2
        left = (previous[0] + center) / 2 if previous and previous[1] else center - radius
        right = (following[0] + center) / 2 if following and following[1] else center + radius
        if bands and bands[-1][1] == left:
            bands[-1] = (bands[-1][0], right)
        else:
            bands.append((left, right))
    return tuple(bands)
