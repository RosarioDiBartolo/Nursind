"""Page-local evidence independent of the selected parser's day grammar."""

import re
from collections import Counter

from core.parsing import normalize_text
from .parsers.common import iter_preferred_lines
from .parsers.punch_columns import parse_time
from .row_features import labelled_columns, row_date
from core.events.extraction.text_columns import cells as text_cells, heading_columns


_OCR_DIGITS = str.maketrans("oil", "011")
_DATE = re.compile(r"(?<!\d)\d{1,2}/\d{1,2}/\d{2,4}(?!\d)")
_CLOCK = re.compile(r"(?<!\d)\d{1,2}:\d{2}(?!\d)")
_MARKED = re.compile(r"\b[eu]\s*\d{1,2}:?\d{2}\b", re.I)


def marked_clocks(text):
    """Keep row and direction: repeated times on different days are distinct."""
    clocks = Counter()
    for line in text.splitlines():
        for match in re.finditer(r"(?<!\w)([eu])\s*([0-2oOilI]?[0-9oOilI])[:;.]?([0-5oOilI][0-9oOilI])(?!\w)", line, re.I):
            # Spaced summary labels such as "o r e 10.15" describe durations.
            if re.search(r"\bo\s+r\s+$", line[:match.start()], re.I) and match[1].lower() == "e":
                continue
            if not any(char.isdigit() for char in match[0]):
                continue
            hour, minute = (int(value.lower().translate(_OCR_DIGITS)) for value in match.groups()[1:])
            if hour < 24 or (hour == 24 and not minute):
                clocks[line, match[1].upper(), f"{hour:02}:{minute:02}"] += 1
    return clocks


def unmarked_cells(page):
    """Clock cells tied to a printed column heading or a movement's ora label."""
    cells = Counter()
    columns = ()
    text_columns = {}
    separator = None
    for line in iter_preferred_lines(page):
        if not line.words:
            if row_date(line):
                for slot, start, token in text_cells(line.text, separator):
                    clock = parse_time(token)
                    if clock and slot in text_columns:
                        cells[line.line_no, ("char", start), text_columns[slot], clock[0]] += 1
            else:
                heading = heading_columns(line.text)
                if heading:
                    text_columns, separator = heading
            continue
        if not row_date(line):
            columns = labelled_columns(line) or columns
        movement = re.search(r"\bora\s*:", line.text, re.I)
        if not movement and not (columns and row_date(line)):
            continue
        for index, word in enumerate(line.words):
            parsed = parse_time(word["text"])
            if not parsed:
                continue
            x = (word["x0"] + word["x1"]) / 2
            aligned = [c.kind for c in columns if abs(c.position - x) < c.tolerance]
            if len(aligned) == 1 or movement:
                kind = aligned[0] if len(aligned) == 1 else None
                cells[line.line_no, ("word", index), kind, parsed[0]] += 1
    return cells


def unrecognized_table(text: str, *, recognized_lines: set[str]) -> bool:
    lines = text.splitlines()
    heading = normalize_text(" ".join(lines[:16]))
    attendance = any(word in heading for word in ("presenz", "timbratur", "transiti"))
    period = re.search(r"\bdal\s+\d[\d/]+\s+al\s+\d[\d/]+", heading)
    if not attendance and not period:
        return False
    dated = set()
    clocks = 0
    for line in lines:
        if line in recognized_lines:
            continue
        match = _DATE.search(line)
        if match:
            dated.add(match[0])
            clocks += bool(
                _CLOCK.search(line[match.end() :]) or _MARKED.search(line[match.end() :])
            )
    return len(dated) >= 4 and clocks >= 2
