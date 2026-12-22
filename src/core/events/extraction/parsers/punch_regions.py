"""Geometry of positively labelled punch regions and accounting columns."""

import re

_PUNCH = re.compile(r"timbrature|transiti", re.I)
_ACCOUNT = re.compile(r"giustificativi|lavorato|mensa|assenze|ore|totali?|saldo|debito|credito", re.I)
_DAY = re.compile(r"giorn[oi]|gg|data", re.I)
_OTHER_PUNCH = re.compile(r"(?:ent(?:r(?:ata)?)?|ingresso|usc(?:ita)?|[eu])(?:\d+)?", re.I)


def centered_punch_region(line):
    """Recognize the centered, single Timbrature field surrounded by explicit headers.

    The left edge is the end of Giorno, not the centered Timbrature label.
    The adjacent Tot. and Orario di lavoro prove the right boundary. Direction
    is deliberately not inferred from slot order.
    """
    if not re.match(r"^\s*giorno\s+timbrature\s+tot", line.text, re.I):
        return None
    words = sorted(line.words, key=lambda w: float(w["x0"]))
    tokens = [str(w.get("text", "")).strip().casefold() for w in words]
    if len(tokens) < 6 or tokens[:2] != ["giorno", "timbrature"]:
        return None
    if not re.fullmatch(r"tot(?:\.|ale|ali)?", tokens[2]) or tokens[3:6] != ["orario", "di", "lavoro"]:
        return None
    if any(t != "e" and _OTHER_PUNCH.fullmatch(t) for t in tokens[2:]):
        return None
    left, right = float(words[0]["x1"]), float(words[2]["x0"])
    title = words[1]
    if not left <= float(title["x0"]) < float(title["x1"]) <= right:
        return None
    return (left, right) if left < right else None


def multi_heading_punch_region(line):
    """Candidate-only bounds for the Data / TIMBRATURE / ORE / ORE grid.

    Its group title sits across the middle of the punch grid, not at its left
    edge. Subheadings can be missing from OCR. Limit the title expansion on
    both sides to avoid shift codes and accounting; never derive E/U from it.
    """
    if not re.fullmatch(r"\s*data\s+timbrature\s+ore\s+ore\s+credito/debito\s*", line.text, re.I):
        return None
    words = sorted(line.words, key=lambda w: float(w["x0"]))
    tokens = [str(w.get("text", "")).strip().casefold() for w in words]
    if tokens != ["data", "timbrature", "ore", "ore", "credito/debito"]:
        return None
    _, title, ore, _, _ = words
    left, right = float(title["x0"]), float(title["x1"])
    width = right - left
    if width <= 0:
        return None
    # Reject overlapping/tightly spaced neighbouring headers.
    margin = .25 * width
    if left - float(words[0]["x1"]) < margin or float(ore["x0"]) - right < 2 * margin:
        return None
    return left - margin, right + margin


def labelled_region(line):
    """A single labelled punch area bounded by an adjacent accounting header.

    A second punch header, missing day heading or unlabelled right boundary
    cannot establish an accounting region.
    """
    words = sorted(line.words, key=lambda w: float(w["x0"]))
    tokens = [str(w.get("text", "")).strip() for w in words]
    indices = [i for i, t in enumerate(tokens) if _PUNCH.fullmatch(t)]
    if len(indices) != 1:
        return None
    i = indices[0]
    if (i == 0 or i + 1 >= len(words) or not any(_DAY.fullmatch(t) for t in tokens[:i])
            or not _ACCOUNT.fullmatch(tokens[i + 1])
            or any(_OTHER_PUNCH.fullmatch(t) for t in tokens[i + 1:])):
        return None
    # A later abbreviated "timbr." under the accounting headings is commonly
    # a counter. Without two intervening accounting labels it is ambiguous.
    for j in range(i + 2, len(tokens)):
        if re.fullmatch(r"timbr\.?", tokens[j], re.I) and sum(
                bool(_ACCOUNT.fullmatch(t)) for t in tokens[i + 1:j]) < 2:
            return None
    left, right = float(words[i]["x0"]), float(words[i + 1]["x0"])
    return (left, right) if left < right else None


def accounting_box(box, region):
    """Only a token wholly to the right of an established punch region."""
    return bool(region and box and box[0] >= region[1])


def column_regions(columns):
    """Independent spans of labelled E/U columns; use their neighbouring slots."""
    if len(columns) < 2:
        return ()
    spans = []
    for x, direction, _ in columns:
        if direction:
            gap = min(abs(x - other[0]) for other in columns if other[0] != x)
            spans.append((x - .5 * gap, x + .5 * gap))
    return tuple(spans)
