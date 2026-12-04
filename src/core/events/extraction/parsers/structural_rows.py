"""Shared structural evidence; no format or employer classification."""
from __future__ import annotations

import re
from statistics import median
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

def _same_baseline(a,b):
    if not a or not b:
        return False
    height = min(a[3]-a[1],b[3]-b[1])
    return height > 0 and min(a[3],b[3])-max(a[1],b[1]) >= .6*height

def _spatial_text(line):
    if not line.words:
        return line.text
    try:
        return " ".join(str(w.get("text","")) for w in sorted(line.words,key=lambda w:float(w["x0"])))
    except (KeyError,ValueError,TypeError):
        return line.text

def _has_clock(line):
    text = line.text+" "+_spatial_text(line)
    return bool(_CLOCK.search(text.replace("_","")) or
                re.search(r"(?<!\w)[EU]\s*[:(-]?\s*\d",text,re.I))

def _day_column_anchors(lines,boxes,period):
    """Recognize bare day numbers only in a printed day column with a corroborating sequence."""
    headers = []
    for line,box in zip(lines,boxes):
        for word in line.words:
            token = re.sub(r"[^a-z]","",str(word.get("text","")).lower())
            if token not in {"giorno","giorni","data","gg"}:
                continue
            try:
                headers.append((float(word["x0"]),float(word["x1"]),
                                float(word["y1"]),max(1.,float(word["y1"])-float(word["y0"]))))
            except (KeyError,ValueError,TypeError):
                continue
    proposals = defaultdict(set)
    for left,right,bottom,height in headers:
        found = []
        for i,(line,box) in enumerate(zip(lines,boxes)):
            if not box or box[1] < bottom or not line.words:
                continue
            first = min(line.words,key=lambda w:float(w["x0"]))
            raw = str(first.get("text","")).strip()
            if not re.fullmatch(r"0?[1-9]|[12]\d|3[01]",raw):
                continue
            try:
                x = (float(first["x0"])+float(first["x1"]))/2
            except (KeyError,ValueError,TypeError):
                continue
            if left-height <= x <= right+height:
                found.append((i,int(raw)))
        found.sort(key=lambda item:boxes[item[0]][1])
        values = [day for _,day in found]
        # Distinguish a calendar column from shift numbers and isolated codes.
        if len(set(values)) < 3 or any(a >= b for a,b in zip(values,values[1:])):
            continue
        if sum(b-a == 1 for a,b in zip(values,values[1:])) < 2:
            continue
        for i,day in found:
            dow = ""
            if all(period):
                try:
                    dow = calendar_dow(date(*period,day))
                except ValueError:
                    continue
            proposals[i].add((day,dow))
    return {i:next(iter(values)) for i,values in proposals.items() if len(values)==1}

def daily_rows(lines):
    """Associate printed day evidence with physical lines, preserving their source anchors."""
    lines = list(lines)
    titles = [line.text for line in lines[:12] if re.search(r"\bmese\b",line.text,re.I)]
    periods = {infer_year_month_from_text(t) for t in titles}
    periods = {p for p in periods if all(p)}
    period = next(iter(periods)) if len(periods)==1 else (None,None)
    boxes = [_bbox(line) for line in lines]

    # First identify day evidence independently of punch recognition. A layout
    # extractor can split the left date cell and the punch block into separate
    # physical lines, or concatenate the words in a different reading order.
    anchors = {}
    for i,line in enumerate(lines):
        header = daily_header(line.text,period)
        spatial = daily_header(_spatial_text(line),period)
        if header and spatial and header!=spatial:
            continue
        if header or spatial:
            anchors[i] = header or spatial
    for i,header in _day_column_anchors(lines,boxes,period).items():
        anchors.setdefault(i,header)

    # Look at same-baseline left fragments before considering a continuation.
    # Require a unique day, not the most recent date in reading order.
    for i,(line,box) in enumerate(zip(lines,boxes)):
        if i in anchors or not box or not _has_clock(line):
            continue
        left = [j for j,other in enumerate(boxes) if j!=i and other
                and other[2] <= box[0] and _same_baseline(box,other)]
        left.sort(key=lambda j:boxes[j][0])
        candidates = {anchors[j] for j in left if j in anchors}
        if left:
            joined = " ".join(_spatial_text(lines[j]) for j in left)
            combined = daily_header(joined,period)
            if combined:
                candidates.add(combined)
        days = {day for day,_ in candidates}
        weekdays = {dow for _,dow in candidates if dow}
        if len(days)==1 and len(weekdays)<=1:
            anchors[i] = (next(iter(days)),next(iter(weekdays),""))

    # Daily-row pitch helps distinguish an actual continuation from the next
    # daily row whose date was lost. Explicit blank delimiters remain evidence.
    physical = sorted((boxes[i][1],day) for i,(day,_) in anchors.items() if boxes[i])
    gaps = [y2-y1 for (y1,d1),(y2,d2) in zip(physical,physical[1:])
            if d2==d1+1 and y2>y1]
    pitch = median(gaps) if gaps else None
    previous = None
    last_box = None
    date_right = None
    for i,line in enumerate(lines):
        header = anchors.get(i)
        box = boxes[i]
        if header:
            same_day_fragment = previous==header and _same_baseline(last_box,box)
            previous = header
            last_box = box
            if not same_day_fragment:
                date_right = None
                if len(line.words)>=2 and box:
                    try:
                        date_right = max(float(w["x1"]) for w in sorted(line.words,key=lambda w:float(w["x0"]))[:2])
                    except (KeyError,ValueError,TypeError):
                        pass
            yield line,*header
            continue
        if not previous or not line.text.strip() or _STOP.search(line.text):
            previous = last_box = date_right = None
            continue
        delimited = bool(re.match(r"^\s*[!|]\s*(?:[!|]|1\s)",line.text))
        geometric = False
        if box and last_box and date_right is not None:
            height = max(1.,last_box[3]-last_box[1])
            gap = box[1]-last_box[1]
            limit = min(1.8*height,.7*pitch) if pitch else 1.8*height
            geometric = box[0]>date_right and 0<gap<=limit
        clocks = _CLOCK.findall(line.text.replace("_",""))
        explicit = bool(re.search(r"(?<!\w)[EU]\s*[:(-]?\s*\d",line.text,re.I))
        if (delimited and (clocks or explicit)) or (geometric and (len(clocks)>=2 or explicit)):
            yield line,*previous
            last_box = box
        else:
            previous = last_box = date_right = None
