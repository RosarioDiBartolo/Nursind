"""Shared structural evidence; no format or employer classification."""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import date
from core.parsing import parse_day_header, calendar_dow, infer_year_month_from_text
from .common import iter_preferred_lines

_SHORT_DAY = re.compile(r"^\s*(0?[1-9]|[12]\d|3[01])\s+(L|M|G|V|S|D)(?=\s|[!|]|$)", re.I)
_LONG_DAY = re.compile(r"^\s*(0?[1-9]|[12]\d|3[01])\s*(lu|ma|me|gi|ve|sa|do)(?=[!|:;*])", re.I)
_CLOCK = re.compile(r"(?<!\d)(?:[01]?\d|2[0-3])[:.,][0-5]\d(?!\d)|(?<!\d)24[:.,]00(?!\d)")
_STOP = re.compile(r"\b(?:totali?|riepilogo|saldo|intestazione|elaborazione|stampa)\b", re.I)

def pages(document):
    grouped = defaultdict(list)
    for line in iter_preferred_lines(document):
        grouped[line.page_no].append(line)
    return grouped.values()

def daily_header(text, period=(None, None)):
    header = parse_day_header(text) or parse_day_header(text.split("!", 1)[0].split("|", 1)[0])
    if header:
        return header
    m = _LONG_DAY.match(text)
    if m:
        return int(m[1]), m[2].upper()
    m = _SHORT_DAY.match(text)
    if m:
        day = int(m[1])
        letter = m[2].upper()
        if letter != "M":
            return day, {"L":"LU","G":"GI","V":"VE","S":"SA","D":"DO"}[letter]
        if all(period):
            try:
                dow = calendar_dow(date(*period, day))
                if dow in {"MA", "ME"}:
                    return day, dow
            except ValueError:
                pass
        return day, ""
    m = re.match(r"^[\s.'‘]*([uaeio])\*?\s*(\d{2})\b", text, re.I)
    if m and all(period):
        try:
            day = int(m[2])
            dow = calendar_dow(date(*period, day))
            if dow.endswith(m[1].upper()):
                return day, dow
        except ValueError:
            pass
    return None

def _bbox(line):
    if not line.words:
        return None
    try:
        return (min(float(w["x0"]) for w in line.words),
                min(float(w["y0"]) for w in line.words),
                max(float(w["x1"]) for w in line.words),
                max(float(w["y1"]) for w in line.words))
    except (KeyError, ValueError, TypeError):
        return None

def daily_rows(lines):
    """Yield physical lines with a demonstrated day; never cross a page."""
    titles = [line.text for line in lines[:12] if re.search(r"\bmese\b", line.text, re.I)]
    periods = {infer_year_month_from_text(t) for t in titles}
    periods = {p for p in periods if all(p)}
    period = next(iter(periods)) if len(periods) == 1 else (None, None)
    previous = None
    last_box = None
    date_right = None
    for line in lines:
        header = daily_header(line.text, period)
        box = _bbox(line)
        if header:
            previous = header
            last_box = box
            date_right = None
            if len(line.words) >= 2 and box:
                try:
                    date_right = max(float(w["x1"]) for w in line.words[:2])
                except (KeyError, ValueError, TypeError):
                    pass
            yield line, *header
            continue
        if not previous or not line.text.strip() or _STOP.search(line.text):
            previous = last_box = date_right = None
            continue
        # A printed empty leading cell, or spatially empty date area with
        # immediately adjacent clock-bearing line, is continuation evidence.
        delimited = bool(re.match(r"^\s*[!|]\s*(?:[!|]|1\s)", line.text))
        geometric = False
        if box and last_box and date_right is not None:
            height = max(1.0, last_box[3] - last_box[1])
            geometric = (box[0] > date_right and
                         0 < box[1] - last_box[1] <= 1.8 * height)
        # Reject prose and lines consisting only of a duration/one bare clock.
        clocks = _CLOCK.findall(line.text.replace("_", ""))
        explicit = bool(re.search(r"(?<!\w)[EU]\s*[:(-]?\s*\d", line.text, re.I))
        if (delimited and (clocks or explicit)) or (geometric and (len(clocks) >= 2 or explicit)):
            yield line, *previous
            last_box = box
        else:
            previous = last_box = date_right = None
