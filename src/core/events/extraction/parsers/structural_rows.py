"""Shared structural evidence; no format or employer classification."""
from __future__ import annotations

import re
from statistics import median
from collections import defaultdict
from datetime import date, datetime
from core.parsing import parse_day_header, calendar_dow, infer_year_month_from_text, coerce_year
from .common import iter_preferred_lines
from .printed_day_lanes import bordered_days, numeric_pairs
from .punch_regions import labelled_region
from .short_date_rows import SHORT_DAY, date_rows as short_date_rows
from .weekday_short_date import date_rows as weekday_short_dates
from .weekday_only_grid import prove as weekday_grid_proof

_SHORT_DAY = re.compile(r"^\s*(0?[1-9]|[12]\d|3[01])\s+(L|M|G|V|S|D)(?=\s|[!|]|$)", re.I)
_LONG_DAY = re.compile(r"^\s*(0?[1-9]|[12]\d|3[01])\s*(lu|ma|me|gi|ve|sa|do)(?=[!|:;*])", re.I)
_DELIMITED_DAY = re.compile(
    r"^\s*[!|]*\s*(?:(?P<day1>0?[1-9]|[12]\d|3[01])\s*[!|]+\s*"
    r"(?P<dow1>lu|ma|me|gi|ve|sa|do)|(?P<dow2>lu|ma|me|gi|ve|sa|do)\.?"
    r"\s*[*!|]+\s*(?P<day2>0?[1-9]|[12]\d|3[01]))(?=\s|[!|;*]|$)", re.I)
_CLOCK = re.compile(r"(?<!\d)(?:[01]?\d|2[0-3])[:.,][0-5]\d(?!\d)|(?<!\d)24[:.,]00(?!\d)")
_STOP = re.compile(r"\b(?:totali?|riepilogo|saldo|intestazione|elaborazione|stampa)\b", re.I)

def summary_line(text):
    return bool(re.match(
        r"^\s*(?:riepilog\w*|totali?\b|debito\s+mensile\b|"
        r"saldo\s+(?:complessivo|mese|al\s+mese|anno)\b|"
        r"scost(?:amenti|\.)\s+(?:negativ\w*|positiv\w*)|"
        r"ind(?:ennit\w*|\.)\s+(?:festiv\w*|notturn\w*)|"
        r"festivit[aà]\s+intere\b|ore\s+anno\s+(?:prec\w*|corr\w*)|"
        r"[A-Z]{2,6}\d{2,5}[A-Z]?\s+(?:ferie|festivit\w*)\b)", text, re.I))


def daily_table_header(text):
    return bool(re.search(r"\b(?:giorn[oi]|gg|data)\b", text, re.I) and re.search(
        r"\b(?:timbratur\w*|transiti|ent\w*|usc\w*|turno)\b", text, re.I))


def probable_daily_prefix(text):
    if daily_header(text) or _DATE_CELL.match(text):
        return True
    # GIO is the printed three-letter weekday abbreviation, not GI plus
    # an OCR zero. It is common on weekly accounting summaries. A separate
    # damaged day cell following a three-letter weekday is still a signal.
    if re.match(r"^\s*gio(?=\s|[!|:;*]|$)", text, re.I):
        return bool(re.match(r"^\s*gio\s+[*!|. ]*[0-9OIlS]{1,2}(?=\s|[!|;*]|$)", text, re.I))
    return bool(re.match(
        r"^\s*(?:lu|ma|me|gi|ve|sa|do)[* .]?\s*[0-9OIlS]{1,2}(?=\s|[!|:;*]|$)", text, re.I))


def summary_regions(lines):
    """Return IDs of positively identified summary lines and their continuations.

    A new printed daily row or calendar/table header ends a summary region.
    A bare "saldo" elsewhere on a page is deliberately not a boundary.
    """
    result = set()
    active = False
    for line in lines:
        text = _spatial_text(line)
        if summary_line(line.text) or summary_line(text):
            active = True
        elif probable_daily_prefix(line.text) or probable_daily_prefix(text):
            active = False
            continue
        elif daily_table_header(text):
            active = False
            continue
        if active:
            result.add(id(line))
    return result


def pages(document):
    grouped = defaultdict(list)
    for line in iter_preferred_lines(document):
        grouped[line.page_no].append(line)
    return grouped.values()

# E/U are explicit punch markers here, not a damaged weekday suffix.
# Deliberately recognize a broad lexical clock shape (also invalid times)
# before any permissive OCR day-header normalization.
_CLOCK_PREFIX = re.compile(r"^\s*[EU]\s*\(?\s*(?:\d{1,2}[:.,]\d{2}|\d{3,4}(?!\d))", re.I)


def explicit_clock_prefix(text):
    return bool(_CLOCK_PREFIX.match(text))


def daily_header(text, period=(None, None)):
    if explicit_clock_prefix(text):
        return None
    header = parse_day_header(text) or parse_day_header(text.split("!", 1)[0].split("|", 1)[0])
    if header:
        return header
    # A printed cell divider can separate the weekday and day number, rather
    # than follow them. Accept only the explicit pair; never reinterpret an
    # arbitrary digit, clock, justification code or full date as a day.
    m = _DELIMITED_DAY.match(text)
    if m:
        return int(m["day1"] or m["day2"]), (m["dow1"] or m["dow2"]).upper()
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

def _complete_calendar_footer(lines, boxes, found, period, left, height, header_index):
    """Prove a complete printed monthly day lane before a separate accounting footer.

    This is not a monotone-prefix heuristic: require all actual day cells 1..month-end,
    regular row geometry, an explicit day/punch header, and independent visual
    footer heading plus multiple accounting labels. A second attendance table or
    physical punch after the candidate boundary vetoes the entire repair.
    """
    from calendar import monthrange
    if not all(period) or not re.search(r"\btimbrature\b", _spatial_text(lines[header_index]), re.I):
        return None
    last = monthrange(*period)[1]
    if len(found) <= last or [day for _,day in found[:last]] != list(range(1,last+1)):
        return None
    real = found[:last]; tail = found[last:]
    real_indices = [i for i,_ in real]
    if real_indices != sorted(real_indices) or not all(i>real_indices[-1] for i,_ in tail):
        return None
    pitch = [boxes[b][1]-boxes[a][1] for a,b in zip(real_indices,real_indices[1:])]
    if not pitch or min(pitch)<=0:
        return None
    typical=median(pitch)
    if max(pitch)>2.5*typical or sum(.55*typical<=x<=1.6*typical for x in pitch)<.8*len(pitch):
        return None
    # Every numeric date remains the original printed value. Corroborate the
    # physical monthly attendance table by explicit E/U clocks on >=3 rows.
    explicit = re.compile(r"(?<!\w)[EU]\s*(?:[01]?\d|2[0-3])[:.,][0-5]\d", re.I)
    if sum(bool(explicit.search(_spatial_text(lines[i]))) for i in real_indices)<3:
        return None
    first_tail=tail[0][0]
    # Full or left-clipped footer labels only within a narrow observed boundary.
    # The clipped alternatives are never accepted alone: require 2 independent
    # accounting-family rows downstream and no later attendance evidence.
    marker = re.compile(r"^\s*(?:totali?|riepilogo|otali?|iepilogo)\b",re.I)
    candidates=[j for j in range(real_indices[-1]+1,first_tail)
                if boxes[j] and boxes[j][1]>boxes[real_indices[-1]][1]
                and boxes[j][1]-boxes[real_indices[-1]][1]<=3*typical
                and boxes[j][0]<=left+height and marker.match(_spatial_text(lines[j]))]
    if not candidates:
        return None
    boundary=min(candidates)
    accounting=re.compile(r"\b(?:ore riconosciut\w*|saldo mensil\w*|ferie (?:residu\w*|spettant\w*)|dovuto mensil\w*|festivit\w* soppress\w*|giorni lavorati nel mese|res\.annuo)\b",re.I)
    suffix=[_spatial_text(line) for line in lines[boundary:]]
    if sum(bool(accounting.search(t)) for t in suffix)<2:
        return None
    if any(explicit.search(t) or (re.match(r"^\s*(?:giorn[oi]|gg|data)\b",t,re.I) and daily_table_header(t)) or _DATE_CELL.match(t)
           or re.search(r"\b(?:cartellino|rilevazione)\b.*\b(?:19|20)\d{2}\b",t,re.I)
           for t in suffix):
        return None
    if any(not accounting.search(_spatial_text(lines[i])) for i,_ in tail):
        return None
    return real,set(range(boundary,len(lines)))


def _clipped_day_column_anchors(lines,boxes,period):
    """Use only literal two-digit day cells in a corroborated, clipped monthly grid.

    Never invent a date from row pitch: the fit validates observed day labels.
    A lost weekday or clipped column heading is not a reason to discard a
    legible numeral. A unique printed month/year and a nearly full calendar
    with explicit punch rows are mandatory.
    """
    from calendar import monthrange
    from core.parsing import month_from_word
    if not all(period):
        return {}
    # Require an actual printed month name and year in the header, not a
    # filename, print timestamp, or period derived from row sequence.
    names = r'gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre'
    printed_periods = {(int(y), month_from_word(m)) for line in lines[:12]
                       for m, y in re.findall(rf'\b({names})\s+((?:19|20)\d{{2}})\b', line.text, re.I)}
    if printed_periods != {period}:
        return {}
    last=monthrange(*period)[1]
    headers=[(i,line) for i,line in enumerate(lines) if re.match(r'^\s*[gilj]{0,3}orno\s+timbrature\b',_spatial_text(line),re.I) and line.words]
    if len(headers) != 1:
        return {}
    i,header=headers[0];w=sorted(header.words,key=lambda w:w['x0'])[0];h=w['y1']-w['y0']
    if h <= 0 or w['x0'] > 2*h:
        return {}
    left,right=w['x0'],w['x1']; c=[]
    for j,line in enumerate(lines[i+1:],i+1):
        if summary_line(line.text) or summary_line(_spatial_text(line)):break
        if not boxes[j]:continue
        tokens=[v for v in line.words if left<=v['x0'] and (v['x0']+v['x1'])/2<=right+.25*h and re.fullmatch(r'\d{2}',str(v['text']).strip()) and 1<=int(v['text'])<=last]
        if len(tokens)!=1:continue
        v=tokens[0];c.append((j,int(v['text']),(v['x0']+v['x1'])/2,(v['y0']+v['y1'])/2))
    best=[];bestscore=None
    for a in c:
        for b in c:
            if b[1]-a[1]<5 or b[3]<=a[3] or abs(b[2]-a[2])>h*.5:continue
            pitch=(b[3]-a[3])/(b[1]-a[1]);
            if not .65*h<=pitch<=2.5*h:continue
            fit=[v for v in c if abs(v[2]-a[2])<=.5*h and abs(v[3]-(a[3]+(v[1]-a[1])*pitch))<=.27*pitch]
            if len({v[1] for v in fit})!=len(fit):continue
            score=(len(fit),-sum(abs(v[3]-(a[3]+(v[1]-a[1])*pitch)) for v in fit))
            if bestscore is None or score>bestscore:bestscore=score;best=fit
    if len(best)<max(12,int(.7*last)) or min(v[1] for v in best)>3 or max(v[1] for v in best)<last-2:return {}
    if sum(bool(re.search(r'(?<!\w)[EU]\d{1,2}[:.,][0-5]\d',_spatial_text(lines[v[0]]),re.I)) for v in best)<4:return {}
    return {j:(day,calendar_dow(date(*period,day))) for j,day,_,_ in best}


def _day_column_anchors(lines,boxes,period,*,proven_footer=None):
    """Recognize bare day numbers only in a printed day column with a corroborating sequence."""
    headers = []
    for header_index,(line,box) in enumerate(zip(lines,boxes)):
        for word in line.words:
            token = re.sub(r"[^a-z]","",str(word.get("text","")).lower())
            if token not in {"giorno","giorni","data","gg"}:
                continue
            try:
                headers.append((float(word["x0"]),float(word["x1"]),
                                float(word["y1"]),max(1.,float(word["y1"])-float(word["y0"])),header_index))
            except (KeyError,ValueError,TypeError):
                continue
    proposals = defaultdict(set)
    attendance_headers={h[-1] for h in headers if re.match(r'^\s*(?:giorn[oi]|gg|data)\s+timbrature\b',_spatial_text(lines[h[-1]]),re.I)}
    for left,right,bottom,height,header_index in headers:
        found = []
        for i,(line,box) in enumerate(zip(lines,boxes)):
            if not box or box[1] < bottom or not line.words:
                continue
            ordered = sorted(line.words, key=lambda w: float(w["x0"]))
            # Standalone cell borders are not the day cell. Preserve the
            # actual token coordinates for the sequence/column check below.
            first = next((w for w in ordered if not re.fullmatch(r"[!|]+", str(w.get("text", "")).strip())), None)
            if first is None:
                continue
            raw = str(first.get("text","")).strip().strip("!|").strip()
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
        if attendance_headers=={header_index} and any(a>=b for a,b in zip(values,values[1:])):
            bounded=_complete_calendar_footer(lines,boxes,found,period,left,height,header_index)
            if bounded:
                found,footer=bounded
                values=[day for _,day in found]
                if proven_footer is not None:
                    proven_footer.update(footer)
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
    supplemental = {}
    if all(period):
        supplemental = numeric_pairs(lines, period)
        supplemental.update(bordered_days(lines, period, daily_table_header, summary_line))
    return {**supplemental, **_clipped_day_column_anchors(lines, boxes, period),
            **{i:next(iter(values)) for i,values in proposals.items() if len(values)==1}}

_DATE_CELL = re.compile(
    r"^\s*(?:(?P<dow>lun|mar|mer|gio|ven|sab|dom)\.?\s+)?"
    r"(?P<day>\d{1,2})/(?P<month>\d{1,2})/(?P<year>\d{4}|\d{2})\b", re.I)
_PERIOD_RANGE = re.compile(
    r"\bdal\s+(\d{1,2}/\d{1,2}/\d{4})\s+al\s+(\d{1,2}/\d{1,2}/\d{4})\b", re.I)


def printed_period(lines):
    ranges = set()
    for line in lines:
        for start, end in _PERIOD_RANGE.findall(line.text):
            try:
                ranges.add(tuple(datetime.strptime(v, "%d/%m/%Y").date() for v in (start, end)))
            except ValueError:
                return None
    return next(iter(ranges)) if len(ranges) == 1 else None


def printed_day(match, bounds):
    year = match["year"]
    years = [coerce_year(year)] if coerce_year(year) else []
    if len(year) == 2 and bounds:
        years = [y for y in range(bounds[0].year, bounds[1].year + 1) if y % 100 == int(year)]
    dates = []
    for y in years:
        try:
            day = date(y, int(match["month"]), int(match["day"]))
        except ValueError:
            continue
        if bounds and not bounds[0] <= day <= bounds[1]:
            continue
        if not match["dow"] or calendar_dow(day) == match["dow"][:2].upper():
            dates.append(day)
    return dates[0] if len(dates) == 1 else None


# An explicit continuation can contain either a compact or separated clock,
# including multiple attached accessories. Match the entire line, not merely
# the presence of a clock somewhere in an accounting/summary row.
_WRAP_TOKEN = r"[EU]\s*(?:(?:[01]?\d|2[0-3])[:.,]?[0-5]\d|24[:.,]?00)(?:\[\d*\]|-[A-Za-z0-9]+|[A-Za-z])*"
_WRAP_LINE = re.compile(rf"^\s*{_WRAP_TOKEN}(?:\s+{_WRAP_TOKEN})*\s*$", re.I)


_WRAP_CLOCK = r"(?:[01]?\d|2[0-3])[:.,][0-5]\d|24[:.,]00"
_WRAP_WORD = re.compile(
    rf"[EU]\s*(?:(?:{_WRAP_CLOCK})|\((?:{_WRAP_CLOCK})\)\d{{0,3}}|"
    rf"(?:[01]?\d|2[0-3])[0-5]\d|2400)(?:\[[\d*]*\]|-[A-Za-z0-9]+|[A-Za-z])*", re.I)
_WRAP_CLOCK_WORD = re.compile(
    rf"(?:(?:{_WRAP_CLOCK})|\((?:{_WRAP_CLOCK})\)\d{{0,3}}|(?:[01]?\d|2[0-3])[0-5]\d|2400)"
    rf"(?:\[[\d*]*\]|-[A-Za-z0-9]+|[A-Za-z])*", re.I)
_WRAP_ACCESSORY = re.compile(r"(?:[A-Za-z]{1,2}|\d{1,3})")


def _wrapped_punch_shape(line):
    """Recognize only a punch run plus physically adjacent short accessories."""
    if not explicit_clock_prefix(_spatial_text(line)):
        return False
    if not line.words:
        return bool(_WRAP_LINE.fullmatch(_spatial_text(line)))
    try:
        words = sorted(line.words, key=lambda w: float(w["x0"]))
        i, last = 0, None
        saw_border = False
        while i < len(words):
            w = words[i]
            raw = str(w["text"]).strip()
            if re.fullmatch(r"[!|]+", raw) and last is not None:
                saw_border = True
                i += 1
                continue
            if saw_border:
                return False
            if _WRAP_WORD.fullmatch(raw):
                last = w
            elif raw.upper() in {"E", "U"} and i + 1 < len(words):
                following = words[i + 1]
                gap = float(following["x0"]) - float(w["x1"])
                height = min(float(w["y1"]) - float(w["y0"]), float(following["y1"]) - float(following["y0"]))
                if height <= 0 or not -.2 * height <= gap <= 1.5 * height or not _WRAP_CLOCK_WORD.fullmatch(str(following["text"])):
                    return False
                last = following
                i += 1
            elif last is not None and _WRAP_ACCESSORY.fullmatch(raw):
                gap = float(w["x0"]) - float(last["x1"])
                height = float(last["y1"]) - float(last["y0"])
                if height <= 0 or not -.2 * height <= gap <= 1.0 * height:
                    return False
                last = w
            else:
                return False
            i += 1
        return last is not None
    except (TypeError, ValueError, KeyError):
        return False


def _explicit_positions(line):
    positions = []
    for word in line.words:
        if re.match(r"^[EU](?=\d|\(|\s*$)", str(word.get("text", "")), re.I):
            try:
                positions.append(float(word["x0"]))
            except (KeyError, TypeError, ValueError):
                return []
    return positions


_PRINTED_WEEKDAY = (r"lu(?:n(?:ed[ìi])?)?|ma(?:r(?:ted[ìi])?)?|me(?:r(?:coled[ìi])?)?|"
                    r"gi(?:o(?:ved[ìi])?)?|ve(?:n(?:erd[ìi])?)?|sa(?:b(?:ato)?)?|do(?:m(?:enica)?)?")
_DAY_PAIR = re.compile(
    rf"^\s*(?:(?:0?[1-9]|[12]\d|3[01])\s*[!|]?\s*(?:{_PRINTED_WEEKDAY})"
    rf"|(?:{_PRINTED_WEEKDAY})\.?\s*[*!|]?\s*(?:0?[1-9]|[12]\d|3[01]))"
    r"(?=\s|[!|:;*]|$)", re.I)


def _observed_day_lane(line):
    """Require printed day evidence rather than a damaged single weekday glyph."""
    text = _spatial_text(line)
    return bool(SHORT_DAY.match(text) or _DATE_CELL.match(text) or _DAY_PAIR.match(text)
                or _DELIMITED_DAY.match(text) or _SHORT_DAY.match(text))


def _clear_wrap_lane(parent, child, box, height):
    """Allow right-hand overhang only when the day and punch area is clear."""
    columns = _explicit_positions(parent)
    starts = _explicit_positions(child)
    if not columns or not starts or any(
            min(abs(x - c) for c in columns) > height for x in starts):
        return False
    right = max(box[2], max(columns)) + height
    return all(float(w["x0"]) > right or float(w["y1"]) <= box[1]
               for w in parent.words)


_WRAP_ACCOUNT = re.compile(rf"(?:{_WRAP_CLOCK})(?:-(?:{_WRAP_CLOCK})-[A-Z]{{2,}}\d+[A-Z]*)?", re.I)


def _wrapped_with_accounting(lines, left, index, blocked, height):
    """Allow a duration or coded absence interval outside the signed punch band."""
    # A new table heading is a barrier in daily_rows, as are unresolved
    # dates and summaries. Never borrow an older header across any of them.
    header = max((i for i in blocked if i < left), default=None)
    if header is None or not daily_table_header(_spatial_text(lines[header])):
        return False
    try:
        region = labelled_region(lines[header])
        columns = _explicit_positions(lines[left])
        if not region or not columns:
            return False
        words = sorted(lines[index].words, key=lambda w: float(w["x0"]))
        if (len(words) < 2 or not region[1] <= float(words[-1]["x0"]) < float(words[-1]["x1"])
                or not _WRAP_ACCOUNT.fullmatch(str(words[-1]["text"]).strip())):
            return False
        return all(_WRAP_WORD.fullmatch(str(w["text"]).strip())
                   and region[0] <= float(w["x0"]) < float(w["x1"]) <= region[1]
                   and any(abs(float(w["x0"]) - x) <= height for x in columns)
                   for w in words[:-1])
    except (KeyError, TypeError, ValueError):
        return False


def _wrapped_explicit_lines(lines, boxes, anchors, blocked):
    """Prove a complete continuation run between consecutive printed dates.

    Compare every physical line with the neighbouring punch columns and local
    line height. Never cross an unresolved date, section boundary or missing
    printed day. Return physical indices so source anchors remain unchanged.
    """
    accepted = set()
    ordered = sorted(anchors)
    for left, right in zip(ordered, ordered[1:]):
        if (right <= left + 1 or anchors[right][0] != anchors[left][0] + 1
                or not _observed_day_lane(lines[left]) or not _observed_day_lane(lines[right])):
            continue
        indices = range(left, right + 1)
        if any(i in blocked or not boxes[i] for i in indices):
            continue
        before, after = boxes[left], boxes[right]
        height = min(boxes[i][3] - boxes[i][1] for i in indices)
        if height <= 0 or abs(before[0] - after[0]) > height:
            continue
        if any(not (0 < boxes[i + 1][1] - boxes[i][1] <= 2.5 * height)
               or (boxes[i][3] > boxes[i + 1][1] + .2 * height
                   and not (i == left and not _same_baseline(before, boxes[i + 1])
                            and _clear_wrap_lane(lines[i], lines[i + 1], boxes[i + 1], height)))
               for i in range(left, right)):
            continue
        columns = _explicit_positions(lines[left]) + _explicit_positions(lines[right])
        if not columns:
            continue
        for i in range(left + 1, right):
            positions = _explicit_positions(lines[i])
            if (not positions
                    or boxes[i][0] <= max(before[0], after[0])
                    or any(min(abs(x - column) for column in columns) > height for x in positions)
                    or not (_wrapped_punch_shape(lines[i])
                            or _wrapped_with_accounting(lines, left, i, blocked, height))):
                break
        else:
            accepted.update(range(left + 1, right))
    return accepted


def daily_rows(lines):
    """Associate printed day evidence with physical lines, preserving their source anchors."""
    lines = list(lines)
    grid_diagnostics = {}
    weekday_grid = weekday_grid_proof(lines, diagnostics=grid_diagnostics)
    if weekday_grid:
        # Dates are inferred from the complete calendar, not printed day numerals.
        for i, value in weekday_grid["rows"].items():
            yield lines[i], value.day, calendar_dow(value), None
        return
    if grid_diagnostics.get('weekday_only_candidate'):
        return  # incomplete/conflicting weekday grid: no numeric fallback
    titles = [line.text for line in lines[:12]]
    periods = {infer_year_month_from_text(t) for t in titles}
    periods = {p for p in periods if all(p)}
    period = next(iter(periods)) if len(periods)==1 else (None,None)
    bounds = printed_period(lines)
    printed = {}
    blocked = set()
    boxes = [_bbox(line) for line in lines]
    summaries = summary_regions(lines)
    proven_footer=set()
    day_columns=_day_column_anchors(lines,boxes,period,proven_footer=proven_footer)
    summaries.update(id(lines[i]) for i in proven_footer)
    # Only independently valid weekday/date pairs corroborate a damaged year.
    # A single conflicting row or a filename cannot establish a correction.
    date_cells = {}
    votes = defaultdict(set)
    for i, line in enumerate(lines):
        if id(line) in summaries:
            continue
        cell = _DATE_CELL.match(line.text) or _DATE_CELL.match(_spatial_text(line))
        if not cell:
            continue
        if not cell["dow"]:
            tail = cell.string[cell.end():]
            # Do not mistake a print timestamp or a movement-list record for
            # a monthly day cell.
            if re.match(r"\s+(?:ora\s*:\s*)?\d{1,2}[:.,]\d{2}\s+(?:(?:verso\s*[:)]\s*)?(?:am|pm|entrata|uscita|[EU]))\b", tail, re.I):
                continue
            if not _has_clock(line):
                continue
        date_cells[i] = cell
        value = printed_day(cell, bounds)
        if value and cell["dow"]:
            votes[(value.year, value.month)].add(value.day)
    supported = {p for p, days in votes.items() if len(days) >= 2}
    corroborated = next(iter(supported)) if len(supported) == 1 and len(votes) == 1 else None
    if corroborated and all(period) and corroborated != period:
        corroborated = None

    # First identify day evidence independently of punch recognition. A layout
    # extractor can split the left date cell and the punch block into separate
    # physical lines, or concatenate the words in a different reading order.
    anchors = {}
    short_dates = short_date_rows(lines)
    short_dates.update(weekday_short_dates(lines))
    for i,line in enumerate(lines):
        if id(line) in summaries:
            blocked.add(i)
            continue
        if i in short_dates:
            value = short_dates[i]
            if value:
                printed[i] = value
                anchors[i] = (value.day, calendar_dow(value))
            else:
                blocked.add(i)
            continue
        cell = date_cells.get(i)
        if cell:
            value = printed_day(cell, bounds)
            if not cell["dow"] and not (bounds or corroborated or all(period)
                    or re.search(r"(?<!\w)[EU]\s*[:(-]?\s*\d", line.text, re.I)):
                value = None
            if value and not cell["dow"] and (corroborated or (period if all(period) else None)):
                if (value.year, value.month) != (corroborated or period):
                    value = None
            # Preserve the source text; only repair the year when the printed
            # month/day and weekday agree with a unique corroborated period.
            if value is None and cell["dow"] and corroborated:
                year, month = corroborated
                if int(cell["month"]) == month:
                    try:
                        repaired = date(year, month, int(cell["day"]))
                        if (not bounds or bounds[0] <= repaired <= bounds[1]) and calendar_dow(repaired) == cell["dow"][:2].upper():
                            value = repaired
                    except ValueError:
                        pass
            if value:
                printed[i] = value
                anchors[i] = (value.day, calendar_dow(value))
            else:
                blocked.add(i)
            continue
        spatial_text = _spatial_text(line)
        header = daily_header(line.text,period)
        spatial = daily_header(spatial_text,period)
        if header and spatial and header!=spatial:
            blocked.add(i)
            continue
        if header or spatial:
            candidate = header or spatial
            if all(period):
                try:
                    date(*period, candidate[0])
                except ValueError:
                    blocked.add(i)
                    continue
            anchors[i] = candidate
        elif daily_table_header(spatial_text):
            blocked.add(i)
    for i,header in day_columns.items():
        if i not in blocked:
            anchors.setdefault(i,header)

    # Recover a damaged weekday-first day cell only when both neighbours and
    # the calendar prove the date. Never infer it from the previous day alone.
    if all(period):
        known = sorted((i for i in anchors if boxes[i]), key=lambda i: boxes[i][1])
        for left, right in zip(known, known[1:]):
            a, b = anchors[left][0], anchors[right][0]
            if b != a + 2 or not (left < right) or any(i in blocked for i in range(left, right + 1)):
                continue
            try:
                if any(anchors[j][1] and calendar_dow(date(*period, anchors[j][0])) != anchors[j][1]
                       for j in (left, right)):
                    continue
            except ValueError:
                continue
            first, last = boxes[left], boxes[right]
            height = min(first[3] - first[1], last[3] - last[1])
            if height <= 0 or abs(first[0] - last[0]) > height:
                continue
            options = []
            for i in range(left + 1, right):
                box = boxes[i]
                if i in anchors or i in blocked or not box:
                    continue
                if abs(box[0] - first[0]) > height or not first[1] < box[1] < last[1]:
                    continue
                if abs(box[1] - (first[1] + last[1]) / 2) > height * .6:
                    continue
                match = re.match(r"^\s*(lu|ma|me|gi|ve|sa|do)\s*([0-9OIlS]{2})(?=\s|[!|:;*]|$)", _spatial_text(lines[i]), re.I)
                if not match:
                    continue
                raw = match[2].upper().translate(str.maketrans({"O":"0","I":"1","L":"1","S":"5"}))
                try:
                    day = date(*period, int(raw))
                except ValueError:
                    continue
                if day.day == a + 1 and calendar_dow(day) == match[1].upper():
                    options.append((i, day))
            if len(options) == 1:
                i, value = options[0]
                anchors[i] = (value.day, calendar_dow(value))
    # Look at same-baseline left fragments before considering a continuation.
    # Require a unique day, not the most recent date in reading order.
    for i,(line,box) in enumerate(zip(lines,boxes)):
        if i in anchors or i in blocked or not box or not _has_clock(line):
            continue
        left = [j for j,other in enumerate(boxes) if j!=i and other
                and other[2] <= box[0] and _same_baseline(box,other)]
        left.sort(key=lambda j:boxes[j][0])
        prefixed = explicit_clock_prefix(line.text) or explicit_clock_prefix(_spatial_text(line))
        candidates = {anchors[j] for j in left if j in anchors
                      and (not prefixed or _observed_day_lane(lines[j]))}
        if left:
            joined = " ".join(_spatial_text(lines[j]) for j in left)
            combined = daily_header(joined,period)
            if combined and (not prefixed or _DAY_PAIR.match(joined) or _DELIMITED_DAY.match(joined)
                             or _SHORT_DAY.match(joined)):
                candidates.add(combined)
        days = {day for day,_ in candidates}
        weekdays = {dow for _,dow in candidates if dow}
        dates = {printed[j] for j in left if j in printed}
        if len(days)==1 and len(weekdays)<=1 and len(dates)<=1:
            if dates:
                printed[i] = next(iter(dates))
            anchors[i] = (next(iter(days)),next(iter(weekdays),""))

    # Daily-row pitch helps distinguish an actual continuation from the next
    # daily row whose date was lost. Explicit blank delimiters remain evidence.
    physical = sorted((boxes[i][1],day) for i,(day,_) in anchors.items() if boxes[i])
    gaps = [y2-y1 for (y1,d1),(y2,d2) in zip(physical,physical[1:])
            if d2==d1+1 and y2>y1]
    pitch = median(gaps) if gaps else None
    next_day = {a: anchors[b][0] for a, b in zip(sorted(anchors), sorted(anchors)[1:])}
    # Prove complete runs before assigning any physical continuation.
    wrapped = _wrapped_explicit_lines(lines, boxes, anchors, blocked)
    previous = None
    last_box = None
    date_right = None
    for i,line in enumerate(lines):
        header = anchors.get(i)
        box = boxes[i]
        if header:
            same_day_fragment = previous==header and _same_baseline(last_box,box)
            anchor_index = i
            previous = header
            previous_date = printed.get(i)
            last_box = box
            if not same_day_fragment:
                date_right = None
                if len(line.words)>=2 and box:
                    try:
                        ordered_words = sorted(line.words,key=lambda w:float(w["x0"]))
                        date_words = [w for w in ordered_words[:2] if re.search(
                            r"\d{1,2}/\d{1,2}/\d{2,4}", str(w.get("text", "")))]
                        date_right = max(float(w["x1"]) for w in (date_words or ordered_words[:2]))
                    except (KeyError,ValueError,TypeError):
                        pass
            yield line,*header,previous_date
            continue
        if (i in blocked or not previous or not line.text.strip()
                or _STOP.search(line.text) or probable_daily_prefix(line.text)
                or probable_daily_prefix(_spatial_text(line))):
            previous = last_box = date_right = None
            continue
        delimited = bool(re.match(r"^\s*[!|]\s*(?:[!|]|1\s)",line.text))
        geometric = False
        if box and last_box and date_right is not None:
            height = max(1.,last_box[3]-last_box[1])
            gap = box[1]-last_box[1]
            limit = min(1.8*height,.7*pitch) if pitch else 1.8*height
            # A wrapped line between consecutive printed dates can consume a
            # full row pitch. Require alignment to the prior first punch cell.
            prior_words = lines[anchor_index].words
            first_x = [float(w["x0"]) for w in prior_words
                       if re.match(r"^[EU](?=\d|\s*$)", str(w.get("text", "")), re.I)]
            bracketed = (i == anchor_index+1 and next_day.get(anchor_index) == previous[0]+1
                         and i+1 in anchors and first_x and abs(box[0]-min(first_x)) < height/2
                         and re.match(r"^\s*[EU]\s*\d", line.text, re.I))
            if bracketed:
                limit = 2.5*height
            geometric = box[0]>date_right and 0<gap<=limit
        clocks = _CLOCK.findall(line.text.replace("_",""))
        explicit = bool(re.search(r"(?<!\w)[EU]\s*[:(-]?\s*\d",line.text,re.I))
        # Explicit-only lines must satisfy the complete run proof. A clock-
        # shaped accounting total after the final day is not a new daily row.
        explicit_only = explicit_clock_prefix(line.text) or explicit_clock_prefix(_spatial_text(line))
        bracketed_day = next_day.get(anchor_index) == previous[0] + 1
        next_anchor = anchors.get(i + 1)
        bracketed_delimiter = (delimited and i == anchor_index + 1
                               and next_anchor and next_anchor[0] == previous[0] + 1
                               and box and last_box and 0 < box[1] - last_box[1]
                               and box[1] < boxes[i + 1][1]) if i + 1 < len(boxes) and boxes[i + 1] else False
        if ((not explicit_only and delimited and (geometric or bracketed_delimiter) and (clocks or explicit))
                or (geometric and bracketed_day and not explicit_only and (len(clocks)>=2 or explicit))
                or i in wrapped):
            yield line,*previous,previous_date
            last_box = box
        else:
            previous = last_box = date_right = None
