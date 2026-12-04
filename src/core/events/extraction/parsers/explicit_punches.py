"""Extract only punches with a demonstrated explicit direction."""
from dataclasses import replace
import re
from .base import BaseFormatParser
from .common import explicit_events_for_line, to_row_result, _event_word_position, _union_bbox
from ..models import ParsedEvent
from .punch_columns import parse_time
from .structural_rows import pages, daily_rows

_CLOCK = r"(?:[01]?\d|2[0-3])[:.,][0-5]\d|24[:.,]00"
_MARKER = r"entrata|uscita|ingresso|[EU]"
# The terminal identifier is not part of the clock (e.g. U2342-003).
_COMPACT = re.compile(r"(?P<kind>[EU])(?P<clock>\d{3,4}|(?:[0-2]?\d)[:.,]\d{2})(?:-[A-Za-z0-9]+|[A-Za-z])?", re.I)

def _clock(raw):
    token = str(raw).strip()
    if re.fullmatch(r"\d{3,4}", token):
        token = token[:-2] + ":" + token[-2:]
    result = parse_time(token)
    return result[0] if result else None

def _direction(raw):
    value = str(raw).strip().lower()
    return {"e":"E","entrata":"E","ingresso":"E","u":"U","uscita":"U"}.get(value)

def _geometry(word):
    try:
        box = tuple(float(word[k]) for k in ("x0","y0","x1","y1"))
        return box if box[2]>box[0] and box[3]>box[1] else None
    except (KeyError, ValueError, TypeError):
        return None

def _close(left, right):
    a,b = _geometry(left),_geometry(right)
    if a is None or b is None:
        return False
    height = min(a[3]-a[1],b[3]-b[1])
    overlap = min(a[3],b[3])-max(a[1],b[1])
    return overlap >= .6*height and -.2*height <= b[0]-a[2] <= 1.5*height

def _geometric_signals(line, day, dow):
    """Recognize adjacent words using actual coordinates, not reconstructed text order."""
    ordered = sorted(((i,w) for i,w in enumerate(line.words) if _geometry(w)),
                     key=lambda item: _geometry(item[1])[0])
    events = []
    used = set()

    def add(clock, kind, members, raw, pattern):
        indices = [i for i,_ in members]
        # Never create a word range covering unrelated source tokens.
        clock_index = members[-1][0] if pattern == "prefix_words" else members[0][0]
        if max(indices)-min(indices)+1 == len(indices):
            start,end = min(indices),max(indices)
        else:
            start=end=clock_index
        events.append(ParsedEvent(line,day,dow,kind,clock,raw,
                    "explicit_punches:"+pattern,source_origin="layout_explicit",
                    source_word_start=start,source_word_end=end,
                    **_union_bbox(w for _,w in members)))
        used.update(indices)

    for i,w in ordered:
        raw = str(w.get("text","")).strip()
        match = _COMPACT.fullmatch(raw)
        if match and (clock := _clock(match["clock"])):
            add(clock,match["kind"].upper(),[(i,w)],raw,"compact_word")
    for left,right in zip(ordered,ordered[1:]):
        i,a=left
        j,b=right
        if i in used or j in used or not _close(a,b):
            continue
        kind = _direction(a.get("text",""))
        clock = _clock(b.get("text",""))
        if kind and clock:
            add(clock,kind,[left,right],str(a["text"])+" "+str(b["text"]),"prefix_words")
    for left,right in zip(ordered,ordered[1:]):
        i,a=left
        j,b=right
        if i in used or j in used or not _close(a,b):
            continue
        kind = _direction(b.get("text",""))
        clock = _clock(a.get("text",""))
        if kind and clock:
            add(clock,kind,[left,right],str(a["text"])+" "+str(b["text"]),"suffix_words")
    return events,used

def explicit_signals(line, day, dow):
    """Shared lexical/geometry primitive for extraction and independent coverage checks."""
    events,used = _geometric_signals(line,day,dow)
    normalized = re.sub(r"(?<=\d)[.,](?=\d{2}(?!\d))", ":", line.text)
    candidate = replace(line,text=normalized,words=tuple({
        **w,"text":re.sub(r"(?<=\d)[.,](?=\d{2}(?!\d))",":",str(w.get("text","")))
    } for w in line.words))
    lexical = list(explicit_events_for_line(candidate,day=day,dow=dow))
    extra = []
    for pattern in (
        rf"(?<!\w)(?P<kind>{_MARKER})\s*[:=-]?\s*(?P<time>{_CLOCK})(?!\d)",
        rf"(?<!\d)(?P<time>{_CLOCK})\s*(?P<kind>{_MARKER})(?!\w)",
    ):
        for match in re.finditer(pattern,line.text,re.I):
            if any(match.start()<e.match_end and e.match_start<match.end() for e in (*lexical,*extra)):
                continue
            clock=_clock(match["time"])
            if not clock:
                continue
            extra.append(ParsedEvent(line,day,dow,_direction(match["kind"]),clock,match.group(),
                         "adjacent_direction",match_start=match.start(),match_end=match.end(),
                         **_event_word_position(line,match_start=match.start(),match_end=match.end())))
    for e in (*lexical,*extra):
        start,end=e.source_word_start,e.source_word_end
        indices=set(range(start,end+1)) if start is not None and end is not None else set()
        if indices & used:
            continue
        # A text match without an anchor is unsafe on a page with words:
        # otherwise it can duplicate a geometrically recovered event.
        if line.words and not indices:
            continue
        # Preserve text-only and glued-token cases, but do not trust a text
        # association between distinct words that are spatially unrelated.
        if len(indices)>1:
            members=[line.words[i] for i in sorted(indices)]
            if all(_geometry(w) for w in members) and not all(_close(a,b) for a,b in zip(members,members[1:])):
                continue
        events.append(replace(e,line=line,event_raw=line.text[e.match_start:e.match_end],
                              event_pattern="explicit_punches:"+e.event_pattern))
    return tuple(sorted(events,key=lambda e:(e.source_word_start if e.source_word_start is not None else (e.match_start or 0),
                                               e.match_start or 0)))

class ExplicitPunchesEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "explicit_punches"
    priority = 10

    def score_document(self, document):
        return 100 if any(row.events for row in self.parse_document(document)) else 0

    def parse_document(self, document):
        rows = []
        for lines in pages(document):
            for line,day,dow in daily_rows(lines):
                rows.append(to_row_result(day,dow,line,explicit_signals(line,day,dow)))
        return tuple(rows)
