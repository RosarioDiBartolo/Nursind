"""Weekday-first DD/MM rows in explicitly dated directional punch tables."""
from collections import Counter
from datetime import datetime, date
import re

WEEKDAY_DATE = re.compile(r"^\s*(lun|mar|mer|gio|ven|sab|dom)\s+(\d{2})/(\d{2})(?=\s|$)", re.I)
PERIOD = re.compile(r"\bStampa marcature \+ ore del periodo (\d{2}/\d{2}/\d{4})\s*-\s*(\d{2}/\d{2}/\d{4})\b", re.I)
HEADER = re.compile(r"^\s*Giorno\s+Ent\.1\s+Usc\.1\s+Ent\.2\s+Usc\.2\s+Ent\.3\s+Usc\.3\s+Ent\.4\s+Usc\.4(?=\s|$)", re.I)
QUALIFIED_CLOCK = re.compile(r"((?:[01]\d|2[0-3]):[0-5]\d|24:00)([+$*])")
DAYS = ("lun", "mar", "mer", "gio", "ven", "sab", "dom")


def _spatial(line):
    return sorted(line.words, key=lambda w: float(w["x0"]))


def _header(line):
    words = _spatial(line)
    if not HEADER.match(" ".join(str(w["text"]) for w in words)):
        return None
    if any(float(a["x1"]) >= float(b["x0"]) for a,b in zip(words[:9],words[1:9])):
        return None
    return words[:9]


def date_rows(lines):
    """Return lane anchors; invalid/unproved date cells map to None.

    One explicit same-month range and three consecutive calendar witnesses
    geometrically aligned under the exact day and eight directional columns.
    No guessed date, no filename fallback, no movement/summary inference.
    """
    try:
        headers = [(i, h) for i,line in enumerate(lines) if (h := _header(line))]
        if len(headers) != 1:
            return {}
        index, header = headers[0]
        bounds = {tuple(datetime.strptime(x, "%d/%m/%Y").date() for x in m.groups())
                  for line in lines[:index] if (m := PERIOD.search(line.text))}
        cells = {}
        for i,line in enumerate(lines[index+1:], index+1):
            ordered = _spatial(line)
            if not ordered:
                continue
            match = WEEKDAY_DATE.match(" ".join(str(w["text"]) for w in ordered))
            if not match or len(ordered) < 2:
                continue
            a,b = ordered[:2]
            h = float(a["y1"])-float(a["y0"])
            if (h <= 0 or abs(float(a["x0"])-float(header[0]["x0"])) > h
                    or float(b["x1"]) >= float(header[1]["x0"])
                    or not -.2*h <= float(b["x0"])-float(a["x1"]) <= 2*h
                    or min(float(a["y1"]),float(b["y1"]))-max(float(a["y0"]),float(b["y0"])) < .6*h):
                continue
            cells[i] = match
        result = dict.fromkeys(cells)
        if len(bounds) != 1:
            return result
        start,end = next(iter(bounds))
        if start > end or (start.year,start.month) != (end.year,end.month):
            return result
        values = {}
        for i,match in cells.items():
            weekday,day,month = match.groups()
            try:
                value = date(start.year,int(month),int(day))
            except ValueError:
                continue
            if start <= value <= end and DAYS[value.weekday()] == weekday.lower():
                values[i] = value
        counts = Counter(values.values())
        unique = {i:v for i,v in values.items() if counts[v] == 1}
        if not any(i+1 in unique and i+2 in unique and unique[i+1].toordinal()==v.toordinal()+1
                   and unique[i+2].toordinal()==v.toordinal()+2 for i,v in unique.items()):
            return result
        if any(a >= b for a,b in zip(unique.values(), list(unique.values())[1:])):
            return result
        result.update(unique)
        return result
    except (TypeError, KeyError, ValueError):
        return {}


def impact_layout(layout):
    """Exact header plus weekday/day-month text; fail closed on missing layout."""
    if not isinstance(layout.get("lines"),list) or not isinstance(layout.get("words"),list):
        return True
    try:
        idx={int(w["word_index"]):w for w in layout["words"]}
        texts=[]
        for line in layout["lines"]:
            texts.extend((line["text"]," ".join(str(idx[int(i)]["text"]) for i in sorted(line["word_indices"], key=lambda j:float(idx[int(j)]["x0"])))))
        return any(HEADER.match(t) for t in texts) and any(WEEKDAY_DATE.match(t) for t in texts)
    except (TypeError,KeyError,ValueError):
        return True
