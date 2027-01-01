"""Extract only punches with a demonstrated explicit direction."""
from dataclasses import replace
import re
from .base import BaseFormatParser
from .common import explicit_events_for_line, _event_word_position, _line_word_spans, _union_bbox
from ..models import ParsedEvent, ParsedRow
from .punch_columns import compact_clock, parse_time
from .printed_day_lanes import compact_pair_rows
from .structural_rows import pages, daily_rows, summary_regions, _spatial_text, _observed_day_lane
from .short_date_rows import SHORT_DAY, PUNCH as SHORT_DATE_PUNCH, CLOCK_TOKEN as SHORT_DATE_CLOCK
from .column_geometry import body_lines, inspect_header
from .column_punches import accounting_event
from .punch_regions import accounting_box, labelled_region, centered_punch_region

_CLOCK = r"(?:[01]?\d|2[0-3])[:.,][0-5]\d|24[:.,]00"
_MARKER = r"entrata|uscita|ingresso|[EU]"
# Attached terminal/accessory codes are not part of the clock. A punch can
# carry several of them (e.g. U21:08[04]-03); keep the entire source word.
_COMPACT = re.compile(r"(?:-\d+)?[|!]*(?P<kind>[EU])(?P<clock>\d{3,4}|(?:[0-2]?\d)[:.,]\d{2})(?:\[\d*\]|-[A-Za-z0-9]+|[A-Za-z])*[|!]*", re.I)

def _clock(raw):
    token = str(raw).strip()
    result = compact_clock(token) if re.fullmatch(r"\d{3,4}", token) else parse_time(token)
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
    spans = {i: (start, end) for i,start,end,_ in _line_word_spans(line)}

    def add(clock, kind, members, raw, pattern, prefix_length=0):
        indices = [i for i,_ in members]
        # Never create a word range covering unrelated source tokens.
        clock_index = members[-1][0] if pattern == "prefix_words" else members[0][0]
        if max(indices)-min(indices)+1 == len(indices):
            start,end = min(indices),max(indices)
        else:
            start=end=clock_index
        char_start = char_end = None
        if all(i in spans for i in indices):
            left = min(spans[i][0] for i in indices)
            right = max(spans[i][1] for i in indices)
            left += prefix_length
            if line.text[left:right].split() == raw.split():
                char_start, char_end = left, right
        events.append(ParsedEvent(line,day,dow,kind,clock,raw,
                    "explicit_punches:"+pattern,source_origin="layout_explicit",
                    source_word_start=start,source_word_end=end,match_start=char_start,match_end=char_end,
                    **_union_bbox(w for _,w in members)))
        used.update(indices)

    for i,w in ordered:
        raw = str(w.get("text","")).strip()
        match = _COMPACT.fullmatch(raw)
        if match and (clock := _clock(match["clock"])):
            start = match.start("kind")
            add(clock, match["kind"].upper(), [(i,w)], raw[start:], "compact_word", start)
    # Consecutive alternating words form a path. An even path has a
    # unique complete pairing; an odd path has competing assignments.
    edges = []
    for pair_index, (left, right) in enumerate(zip(ordered, ordered[1:])):
        i, a = left
        j, b = right
        if i in used or j in used or not _close(a, b):
            continue
        for marker, clock_word, pattern in ((a, b, "prefix_words"), (b, a, "suffix_words")):
            kind, clock = _direction(marker["text"]), _clock(clock_word["text"])
            if kind and clock:
                # A long direction word can be the beginning of a justification
                # description, not a punch marker (code + description).
                marker_raw = str(marker["text"]).strip()
                clock_raw = str(clock_word["text"]).strip()
                marker_pos = pair_index if pattern == "prefix_words" else pair_index + 1
                following = ordered[marker_pos + 1][1] if marker_pos + 1 < len(ordered) else None
                if len(marker_raw) > 1:
                    if following and following is not clock_word and re.fullmatch(
                            r"[^\W\d_]+", str(following["text"])):
                        continue
                    if pattern == "suffix_words" and re.fullmatch(r"\d{3,4}", clock_raw):
                        continue
                edges.append((left, right, kind, clock, pattern))
                break
    groups = []
    for edge in edges:
        if not groups or groups[-1][-1][1][0] != edge[0][0]:
            groups.append([])
        groups[-1].append(edge)
    for group in groups:
        if len(group) % 2 == 0:
            used.update(member[0] for edge in group for member in edge[:2])
            continue
        for left, right, kind, clock, pattern in group[::2]:
            add(clock, kind, [left, right], left[1]["text"]+" "+right[1]["text"], pattern)
    return events,used

def _short_date_signals(line, day, dow):
    """Strict E/U tokens from a short date row. Never accept a partial match."""
    result = []
    if not line.words:
        day_cell = SHORT_DAY.match(line.text)
        if not day_cell:
            return ()
        for match in re.finditer(r"\S+", line.text[day_cell.end():]):
            token = match.group()
            punch = SHORT_DATE_PUNCH.fullmatch(token)
            if punch:
                clock = _clock(punch['clock'])
                start = day_cell.end() + match.start()
                result.append(ParsedEvent(line, day, dow, punch['direction'].upper(), clock, token,
                    "explicit_punches:short_date_token", match_start=start, match_end=start+len(token)))
        return tuple(result)
    ordered = sorted(((i,w) for i,w in enumerate(line.words) if _geometry(w)), key=lambda item:_geometry(item[1])[0])
    spans = {i:(start,end) for i,start,end,_ in _line_word_spans(line)}
    i = 0
    while i < len(ordered):
        idx,word = ordered[i]
        token = str(word['text']).strip()
        punch = SHORT_DATE_PUNCH.fullmatch(token)
        members,kind,clock = [(idx,word)],None,None
        if punch:
            kind,clock = punch['direction'].upper(),_clock(punch['clock'])
        elif token.upper() in {'E','U'} and i+1 < len(ordered):
            following, next_word = ordered[i+1]
            match = SHORT_DATE_CLOCK.fullmatch(str(next_word['text']).strip())
            if match and _close(word,next_word):
                kind,clock = token.upper(),_clock(match['clock'])
                members.append((following,next_word)); i += 1
        if clock and kind:
            indices = [j for j,_ in members]
            start,end=min(indices),max(indices)
            # Do not silently include unrelated source words in an anchor.
            if end-start+1==len(indices):
                offsets = [spans[j] for j in indices] if all(j in spans for j in indices) else None
                result.append(ParsedEvent(line,day,dow,kind,clock," ".join(str(w['text']) for _,w in members),
                    "explicit_punches:short_date_token",source_origin="layout_explicit",
                    source_word_start=start,source_word_end=end,
                    match_start=min(a for a,_ in offsets) if offsets else None,
                    match_end=max(b for _,b in offsets) if offsets else None,
                    **_union_bbox(w for _,w in members)))
        i += 1
    return tuple(sorted(result,key=lambda event:event.source_word_start))


def explicit_signals(line, day, dow):
    """Shared lexical/geometry primitive for extraction and independent coverage checks."""
    if SHORT_DAY.match(line.text) or SHORT_DAY.match(_spatial_text(line)):
        return _short_date_signals(line, day, dow)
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
            if len(match["kind"]) > 1 and match.end("kind") == match.end():
                if re.match(r"\s+[^\W\d_]+", line.text[match.end():]):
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
        end = e.match_end
        accessory = re.match(r"(?:\[\d*\]|-\d+)", line.text[end:])
        if accessory:
            end += accessory.end()
        events.append(replace(e,line=line,event_raw=line.text[e.match_start:end],match_end=end,
                              event_pattern="explicit_punches:"+e.event_pattern))
    # "o r e 21.30" is a split accounting label, not a punch marker.
    # Match the exact E anchor, not every E event sharing the same line.
    fake_markers = {m.end() - 1 for m in re.finditer(r"\bo\s+r\s+e\b", line.text, re.I)}
    spans = {i: (start, end) for i, start, end, _ in _line_word_spans(line)}
    def split_ore(event):
        if event.event_kind != "E":
            return False
        if event.match_start in fake_markers:
            return True
        if event.source_word_start is not None:
            stop = event.source_word_end if event.source_word_end is not None else event.source_word_start
            return any(spans[i][0] in fake_markers for i in range(event.source_word_start, stop + 1) if i in spans)
        return False
    events = [event for event in events if not split_ore(event)]
    return tuple(sorted(events,key=lambda e:(e.source_word_start if e.source_word_start is not None else (e.match_start or 0),
                                               e.match_start or 0)))

# The exact family observed on visually verified Pisa source pages: an OCR
# letter O immediately following the intact direction and preceding an intact
# two-digit hour. Do not repair numeric zeroes, missing markers or digit glyphs.
_EXTRA_O = re.compile(r"(?P<direction>[EU])[oO](?P<clock>0[1-9]:[0-5]\d)")
EXTRA_O_NORMALIZATION = "ocr_explicit_extra_o_prefix"


def extra_o_repairs(lines, daily):
    """Repair only low-confidence words in a repeatedly observed explicit lane.

    At least two other independently recognized daily lines must support the
    physical band and retained direction. Peers must themselves be pristine,
    single-word E/U clocks; no repairs can corroborate other repairs.
    """
    lines = list(lines)
    targets = [(line, i, w, match) for line in lines if id(line) in daily and _observed_day_lane(line)
               for i, w in enumerate(line.words)
               if (match := _EXTRA_O.fullmatch(str(w.get("text", ""))))
               and isinstance(w.get("confidence"), (int, float))
               and 0 <= w["confidence"] < 65 and _geometry(w)]
    if not targets:
        return {}
    summaries = summary_regions(lines)
    peers = []
    signals = {}
    section = 0
    sections = {}
    accounting_regions = {}
    accounting_region = None
    for line in lines:
        header = inspect_header(line)
        labelled = labelled_region(line) or centered_punch_region(line)
        if id(line) in summaries or header or labelled:
            section += 1
            accounting_region = labelled
            continue
        if id(line) not in daily or not _observed_day_lane(line):
            continue
        sections[id(line)] = section
        accounting_regions[id(line)] = accounting_region
        events = explicit_signals(line, daily[id(line)][0], daily[id(line)][1])
        signals[id(line)] = events
        for event in events:
            i = event.source_word_start
            if (i is None or i != event.source_word_end or event.source_origin != "layout_explicit"
                    or not re.fullmatch(r"[EU]0[1-9]:[0-5]\d", str(line.words[i].get("text", "")))):
                continue
            box = _geometry(line.words[i])
            if box and not accounting_box(box, accounting_region):
                peers.append((section, id(line), event.event_kind, box))
    repairs = {}
    for line, i, word, match in targets:
        if id(line) not in sections:
            continue
        if any(event.source_word_start is not None and event.source_word_end is not None
               and event.source_word_start <= i <= event.source_word_end for event in signals[id(line)]):
            continue
        box = _geometry(word)
        if accounting_box(box, accounting_regions[id(line)]):
            continue
        center = (box[0] + box[2]) / 2
        corroborating = {other for section, other, direction, peer in peers
                         if section == sections[id(line)] and other != id(line)
                         and direction == match['direction']
                         and abs(center - (peer[0] + peer[2]) / 2)
                         <= max(2, min(box[2] - box[0], peer[2] - peer[0]) * .6)}
        if len(corroborating) < 2:
            continue
        day, dow = daily[id(line)][:2]
        spans = {j: (start, end) for j, start, end, _ in _line_word_spans(line)}
        start, end = spans.get(i, (None, None))
        repairs.setdefault(id(line), []).append(ParsedEvent(
            line, day, dow, match['direction'], match['clock'], str(word['text']),
            "explicit_punches:extra_o_prefix", match_start=start, match_end=end,
            source_origin="layout_explicit", source_word_start=i, source_word_end=i,
            normalized_from=str(word['text']), normalization_kind=EXTRA_O_NORMALIZATION,
            **_union_bbox([word])))
    return repairs

class ExplicitPunchesEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "explicit_punches"
    priority = 10

    def score_document(self, document):
        return 100 if any(row.events for row in self.parse_document(document)) else 0

    def parse_document(self, document):
        rows = []
        for lines in pages(document):
            body = body_lines(lines)
            daily = {id(line): (day, dow, printed) for line, day, dow, printed in daily_rows(lines)}
            compact = compact_pair_rows(lines, daily)
            summaries = summary_regions(lines)
            repairs = extra_o_repairs(lines, daily)
            columns = ()
            for line in lines:
                if id(line) in summaries:
                    columns = ()
                    continue
                found = inspect_header(line, body=body)
                if found:
                    columns = found.columns
                    # Keep header semantics for all later rows. Recover only the
                    # two original clock words on this independently dated line.
                    if id(line) in compact:
                        day, dow, _ = daily[id(line)]
                        pair = explicit_signals(line, day, dow)
                        if (len(pair) == 2 and all(
                                e.source_word_start == e.source_word_end and e.source_word_start is not None
                                and line.words[e.source_word_start]["text"] == kind + e.event_time_hhmm.replace(":", "")
                                and e.event_kind == kind for e, kind in zip(pair, "EU"))):
                            rows.append(ParsedRow(day, dow, line, pair))
                    continue
                if id(line) not in daily:
                    continue
                day, dow, printed = daily[id(line)]
                events = tuple(e for e in sorted((*explicit_signals(line, day, dow), *repairs.get(id(line), ())),
                                key=lambda e: (e.source_word_start if e.source_word_start is not None else (e.match_start or 0), e.match_start or 0))
                               if not accounting_event(e, columns))
                rows.append(ParsedRow(day, dow, line, events, printed))
        return tuple(rows)
