"""Short printed day/month table rows; no reliance on a vendor or filename."""
from collections import Counter
from datetime import date
import re
from statistics import median

from core.parsing import calendar_dow, infer_year_month_from_text, normalize_text

# Parenthesized weekday is essential evidence. A damaged two-character OCR
# weekday may be repaired only by the two neighbouring explicit day cells.
SHORT_DAY = re.compile(r"^\s*(?P<day>\d{1,2})/(?P<month>\d{1,2})\s*\((?P<dow>[A-Za-z0-9]{2,3})\)(?=\s|$)", re.I)
_WEEKDAYS = {"lu", "ma", "me", "gi", "ve", "sa", "do", "lun", "mar", "mer", "gio", "ven", "sab", "dom"}
_TITLE = re.compile(r"\bcartellino\s+del\s+mese\s+di\s+[a-z]{3,15}\s+\d{4}\b", re.I)
_RANGE = re.compile(r"\b(\d{1,2}/\d{1,2}/\d{4})\s+(\d{1,2}/\d{1,2}/\d{4})\b")
_CLOCK = r"(?:[01]?\d|2[0-3])[:.,][0-5]\d|24[:.,]00"
# Optional device/accessory IDs never become an extra clock. Unknown letters,
# malformed hour/minute and trailing arbitrary punctuation remain gaps.
PUNCH = re.compile(rf"(?P<direction>[EU])(?P<clock>{_CLOCK})(?:/\d{{1,4}})?(?:\([0-9A-Za-z]{{0,4}}\))?[,]?", re.I)
CLOCK_TOKEN = re.compile(rf"(?P<clock>{_CLOCK})(?:/\d{{1,4}})?(?:\([0-9A-Za-z]{{0,4}}\))?[,]?", re.I)
MALFORMED = re.compile(r"^[EU][A-Z0-9?|!]{0,3}\d{1,2}[:.,][\d?OIl]{1,3}(?:[/()0-9A-Za-z?,]*)$", re.I)


def _spatial(line):
    try:
        return sorted(line.words, key=lambda w: float(w['x0']))
    except (TypeError, KeyError, ValueError):
        return []


def _bounds(words):
    try:
        box = (min(float(w['x0']) for w in words), min(float(w['y0']) for w in words),
               max(float(w['x1']) for w in words), max(float(w['y1']) for w in words))
        return box if box[2] > box[0] and box[3] > box[1] else None
    except (TypeError, KeyError, ValueError):
        return None


def _date_cell(line):
    ordered = _spatial(line)
    if not ordered:
        return None
    match = SHORT_DAY.match(' '.join(str(w['text']) for w in ordered))
    if not match:
        return None
    # Date + parenthesized weekday must be a physical left cell, not a
    # concatenation of text columns unrelated in geometry.
    words = ordered[:1] if SHORT_DAY.match(str(ordered[0]['text'])) else ordered[:2]
    box = _bounds(words)
    if not box:
        return None
    if len(words) == 2:
        a, b = map(lambda w: _bounds([w]), words)
        h = min(a[3]-a[1], b[3]-b[1]) if a and b else 0
        if h <= 0 or min(a[3], b[3])-max(a[1], b[1]) < .6*h or not -.2*h <= b[0]-a[2] <= 1.5*h:
            return None
    return match, box


def date_rows(lines):
    """Return exact per-line dates or None for unresolved short day cells.

    Require labelled day/punch table and a unique explicit period. Missing
    year, conflicting month or unproved geometry never invents calendar date.
    """
    cells = {i:cell for i,line in enumerate(lines) if (cell := _date_cell(line))}
    if not cells:
        return {}
    result = {i:None for i in cells}
    first = min(cells)
    headers = [i for i,line in enumerate(lines[:first])
               if re.search(r'\bdata\b', line.text, re.I) and re.search(r'\btimbrature\b',line.text,re.I)]
    if len(headers) != 1:
        return result
    periods = {infer_year_month_from_text(line.text) for line in lines[:first]
               if _TITLE.search(normalize_text(line.text))}
    if len(periods) != 1 or None in next(iter(periods), (None,None)):
        return result
    year,month = next(iter(periods))
    # The visible period may be stated twice (title plus date bounds).
    # Do not let a screenshot timestamp or filename supply the missing year.
    for line in lines[:first]:
        for start,end in _RANGE.findall(line.text):
            try:
                a,b = (date(int(s.split('/')[2]), int(s.split('/')[1]), int(s.split('/')[0])) for s in (start,end))
            except ValueError:
                return result
            if (a.year,a.month) != (year,month) or (b.year,b.month) != (year,month) or b<a:
                return result
    h = median(box[3]-box[1] for _,box in cells.values())
    lane = median(box[0] for _,box in cells.values())
    parsed = {}
    for i,(match,box) in cells.items():
        if abs(box[0]-lane)>h or int(match['month'])!=month:
            continue
        try:
            value=date(year,month,int(match['day']))
        except ValueError:
            continue
        week=match['dow'].casefold()
        parsed[i]=(value,week,box)
    # At least three distinct matching calendar witnesses, with one
    # consecutive pair, all occupying the same physical date column.
    exact={i:value for i,(value,week,_) in parsed.items() if week in _WEEKDAYS and calendar_dow(value)==week[:2].upper()}
    days=set(exact.values())
    if len(days)<3 or not any(b.toordinal()==a.toordinal()+1 for a,b in zip(sorted(days),sorted(days)[1:])):
        return result
    duplicates=Counter(v for v,_,_ in parsed.values())
    for i,value in exact.items():
        if duplicates[value]==1:
            result[i]=value
    for i,(value,week,box) in parsed.items():
        if week in _WEEKDAYS or duplicates[value]!=1 or i-1 not in exact or i+1 not in exact:
            continue
        if exact[i-1].toordinal()+1!=value.toordinal() or exact[i+1].toordinal()-1!=value.toordinal():
            continue
        before,after=parsed[i-1][2],parsed[i+1][2]
        if not before[1]<box[1]<after[1] or abs(box[1]-(before[1]+after[1])/2)>.6*h:
            continue
        result[i]=value
    return result
