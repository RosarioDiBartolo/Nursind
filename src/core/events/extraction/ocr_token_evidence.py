"""Independent visual-context clues for OCR tokens rejected by clock grammar."""
from __future__ import annotations

import re

# Exactly four glyphs (or a punctuated three/four-glyph clock), at least one
# common OCR substitution. Never interpret these substitutions as a reading.
_CLOCK_LIKE = re.compile(r"[|!]*([EU])([0-9OILSB|?]{1,2})[:.,]([0-9OILSB|?]{2})|[|!]*([EU])([0-9OILSB|?]{4})", re.I)
_CONFUSIONS = str.maketrans({"o": "0", "i": "1", "l": "1", "|": "1", "s": "5", "b": "8"})


def malformed_reading(token):
    match = _CLOCK_LIKE.fullmatch(token.strip())
    if not match:
        return None
    if match[1]:
        marker, raw = match[1], match[2].zfill(2) + match[3]
    else:
        marker, raw = match[4], match[5]
    if raw.isdigit():
        return None  # ordinary grammar handles these already
    normalized = raw.lower().translate(_CONFUSIONS)
    if not normalized.isdigit():
        return None
    hour, minute = int(normalized[:2]), int(normalized[2:])
    if minute > 59 or hour > 24 or (hour == 24 and minute):
        return None
    return {"time": f"{hour:02}:{minute:02}", "direction": marker.upper(),
            "basis": "possible_ocr_glyph_substitution"}


def overlaps(a, b):
    return bool(a and b and min(a[2], b[2]) > max(a[0], b[0]) and
                min(a[3], b[3]) > max(a[1], b[1]))


def accounting_slot(box, columns):
    if len(columns) < 2:
        return False
    center = (box[0] + box[2]) / 2
    idx = min(range(len(columns)), key=lambda j: abs(columns[j][0] - center))
    x, direction, _ = columns[idx]
    gap = min(abs(x - c[0]) for j, c in enumerate(columns) if j != idx)
    return direction is None and abs(x - center) < .48 * gap


def punch_context(item, bands, peers):
    box = item["bbox"]
    if any(left <= box[0] < box[2] <= right for left, right in bands):
        return "labelled_punch_region"
    # Require two different daily lines with independently recognized explicit
    # clocks on the same narrow physical band. No fixed template coordinates.
    center = (box[0] + box[2]) / 2
    lines = set()
    for peer in peers:
        b = peer.get("bbox")
        if not b or peer.get("source_origin") != "layout_explicit" or peer.get("line_no") == item["line_no"]:
            continue
        width = min(box[2] - box[0], b[2] - b[0])
        if abs(center - (b[0] + b[2]) / 2) <= max(2, width * .6):
            lines.add(peer.get("line_no"))
    return "repeated_explicit_punch_band" if len(lines) >= 2 else None


def unresolved_tokens(pending, punches, uncertain):
    """Keep one candidate per physical token, independently of parser success."""
    by_line = {}
    for item in [*punches, *uncertain]:
        by_line.setdefault(item.get("line_no"), []).append(item)
    for item, bands in pending:
        if any((item.get("word_index") == prior.get("word_index") or
                item.get("page_word_index") == prior.get("page_word_index") or
                overlaps(item["bbox"], prior.get("bbox")))
               for prior in by_line.get(item["line_no"], ())):
            continue
        context = punch_context(item, bands, punches)
        if not context:
            continue
        reading = malformed_reading(item["text"])
        if reading:
            yield dict(item, kind="ambiguous_clock_token", status="unresolved",
                       reason="ambiguous_ocr_clock_token", possible_readings=[reading],
                       source_origin=context)
        elif isinstance(item.get("confidence"), (int, float)) and 0 <= item["confidence"] < 100:
            yield dict(item, kind="attendance_ocr_token", source_origin=context)
