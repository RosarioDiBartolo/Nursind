"""Read punches from semantically labelled columns, without fixed templates."""
from __future__ import annotations
import re
from collections import defaultdict
from ..models import ParsedEvent, ParsedRow
from .base import BaseFormatParser
from .column_geometry import inspect_header
from .punch_columns import parse_time
from .delimited_punches import scan
from .structural_rows import pages, daily_rows, summary_regions, daily_table_header
from .weekday_short_date import date_rows as weekday_short_dates, QUALIFIED_CLOCK

def accounting_event(event, columns):
    if len(columns) < 2 or event.source_bbox_x0 is None or event.source_bbox_x1 is None:
        return False
    center = (event.source_bbox_x0 + event.source_bbox_x1) / 2
    slot = min(range(len(columns)), key=lambda j: abs(columns[j][0] - center))
    x, direction, _ = columns[slot]
    gap = min(abs(x - other[0]) for j, other in enumerate(columns) if j != slot)
    return direction is None and abs(x - center) < .48 * gap


def _read(word):
    raw = str(word.get("text", ""))
    clean = raw.replace("_", "").strip("!*").rstrip("AM")
    # Explicit prefixes/suffixes remain visible to the independent text engine.
    clean = re.sub(r"^[EU]\s*", "", clean, flags=re.I)
    clean = re.sub(r"\s*[EU]$", "", clean, flags=re.I)
    # A printed lowercase o after a punctuated clock is a card marker, not a digit.
    if re.fullmatch(r"\d{1,2}[:.,]\d{2}[oO]", clean):
        clean = clean[:-1]
    if re.fullmatch(r"\d{3,4}", clean):
        clean = clean[:-2] + ":" + clean[-2:]
    return parse_time(clean)

SUFFIX_NORMALIZATION = "ocr_card_marker_zero_suffix"


COMPACT_NORMALIZATION = "ocr_compact_card_marker_zero_suffix"
FRAGMENT_NORMALIZATION = "ocr_split_punch_clock"


def _observed_slot(word, observed_columns, *, compact_left=False):
    if len(observed_columns) < 2:
        return None
    x0, x1 = float(word["x0"]), float(word["x1"])
    center = (x0 + x1) / 2
    slot = min(range(len(observed_columns)), key=lambda j: abs(observed_columns[j][0] - center))
    x, direction, _ = observed_columns[slot]
    gap = min(abs(x - other[0]) for j, other in enumerate(observed_columns) if j != slot)
    if direction and abs(x - center) < .48 * gap:
        if not compact_left:
            return slot
        left = (observed_columns[slot-1][0]+x)/2 if slot else x-gap/2
        right = (observed_columns[slot+1][0]+x)/2 if slot+1<len(observed_columns) else x+gap/2
        if left <= x0 < x1 <= right:
            return slot
    # Some left-aligned card columns print the marker after the clock;
    # its wide OCR box crosses the midpoint but starts at the observed E/U
    # anchor and ends before the next anchor. No inference across slots.
    if compact_left and direction and slot + 1 < len(observed_columns):
        following, following_direction, _ = observed_columns[slot+1]
        pitch = following-x
        if (following_direction and pitch > 0 and abs(x0-x) <= .18*pitch
                and 0 < x1-x0 <= .92*pitch and x1 <= following-.1*pitch):
            return slot
    return None


def _suffix_clock(word, observed_columns):
    """The printed o can become a trailing 0 only in an observed punch slot."""
    raw = str(word.get("text", ""))
    if not re.fullmatch(r"(?:\d{1,2}[:.,]\d{2}0|\d{4}0)",raw) or _observed_slot(word, observed_columns, compact_left=bool(re.fullmatch(r"\d{4}0",raw))) is None:
        return None
    if re.fullmatch(r"\d{1,2}[:.,]\d{2}0", raw):
        return parse_time(raw[:-1])
    if re.fullmatch(r"\d{4}0", raw):
        return parse_time(raw[:2] + ":" + raw[2:4])
    return None


def _near_same_slot(a,b,columns,*, ambiguous_pair=False):
    slot = _observed_slot(a,columns)
    if slot is None:
        return False
    if slot != _observed_slot(b,columns):
        if not ambiguous_pair or slot != _observed_slot({"x0":a["x0"],"x1":b["x1"]},columns,compact_left=True):
            return False
    h = min(float(a["y1"])-float(a["y0"]),float(b["y1"])-float(b["y0"]))
    gap = float(b["x0"])-float(a["x1"])
    overlap = min(float(a["y1"]),float(b["y1"]))-max(float(a["y0"]),float(b["y0"]))
    return h > 0 and 0 <= gap <= .5*h and overlap >= .7*h


def _repair_group(group, columns):
    """Return (parsed, reason) only for new bounded repairs; never guess fragments."""
    if len(group) == 1:
        word = group[0][1]; parsed = _suffix_clock(word,columns)
        if parsed:
            raw = str(word["text"])
            return parsed, COMPACT_NORMALIZATION if re.fullmatch(r"\d{4}0",raw) else SUFFIX_NORMALIZATION
    elif len(group) == 2:
        a,b = (word for _,word in group)
        if not _near_same_slot(a,b,columns):
            return None
        left,right = str(a["text"]),str(b["text"])
        # HH: + MM was supported before D9. New repairs require an explicit
        # separator and same physical E/U slot, not mere adjacent digits.
        if ((re.fullmatch(r"\d{1,2}[:.,]",left) and re.fullmatch(r"\d{2}0",right))
                or (re.fullmatch(r"\d{1,2}",left) and re.fullmatch(r"[:.,]\d{2}(?:0)?",right))):
            raw = left+right
            parsed = parse_time(raw[:-1] if re.fullmatch(r"\d{1,2}[:.,]\d{2}0",raw) else raw)
            if parsed:
                return parsed, FRAGMENT_NORMALIZATION
    return None


def unresolved_clock_fragments(line, observed_columns, used):
    """Flag malformed clock-like cells, without treating bare zeros as punches."""
    words = sorted(enumerate(line.words), key=lambda item: float(item[1]["x0"]))
    for i,(index,word) in enumerate(words):
        raw = str(word.get("text", ""))
        if _observed_slot(word, observed_columns, compact_left=bool(re.fullmatch(r"\d{4}0",raw))) is None:
            continue
        if index not in used and re.fullmatch(r"\d{4}0|\d{1,2}[:.,]|[:.,]\d{2}(?:0)?",raw):
            yield [word], "unresolved_punch_clock_fragment"
        if i+1 < len(words):
            j,nxt=words[i+1]; right=str(nxt.get("text", ""))
            # Adjacent digit-only fragments can be missing punctuation or a
            # misread marker (e.g. 00 + 006); don't fabricate their clock.
            if (re.fullmatch(r"\d{2}",raw) and re.fullmatch(r"\d{3}",right)
                    and _near_same_slot(word,nxt,observed_columns,ambiguous_pair=True)):
                yield [word,nxt], "ambiguous_digit_fragments"


def _clock_groups(line, observed_columns=()):
    words = sorted(enumerate(line.words), key=lambda item: float(item[1]["x0"]))
    i = 0
    while i < len(words):
        index, word = words[i]
        raw = str(word.get("text", ""))
        parsed = _read(word) or _suffix_clock(word, observed_columns)
        group = [(index, word)]
        if parsed is None and i+1 < len(words) and re.fullmatch(r"\d{1,2}[:.,]", raw):
            j, nxt = words[i+1]
            gap = float(nxt["x0"]) - float(word["x1"])
            height = max(1.0, float(word["y1"])-float(word["y0"]))
            if 0 <= gap <= height and re.fullmatch(r"\d{2}", str(nxt.get("text", ""))):
                parsed = parse_time(raw + str(nxt["text"]))
                if parsed:
                    group.append((j, nxt))
                    i += 1
        if parsed is None and i+1 < len(words):
            repaired = _repair_group([group[0],words[i+1]], observed_columns)
            if repaired:
                parsed = repaired[0]
                group.append(words[i+1]); i += 1
        if parsed:
            yield group, parsed[0]
        i += 1

class ColumnPunchesEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "column_punches"
    priority = 20

    def score_document(self, document):
        return 100 if any(inspect_header(line) for lines in pages(document) for line in lines) else 0

    def parse_document(self, document):
        rows = []
        for lines in pages(document):
            daily = {id(line):(day,dow,printed) for line, day, dow, printed in daily_rows(lines)}
            weekday_cells = {id(lines[i]) for i in weekday_short_dates(lines)}
            columns = ()
            observed_columns = ()
            summaries = summary_regions(lines)
            delimited = scan(lines, daily, summaries)
            for line in lines:
                if id(line) in summaries:
                    columns = observed_columns = ()
                    continue
                found = inspect_header(line)
                if found:
                    columns = found.columns
                    observed_columns = columns if found.geometry == "observed" else ()
                    continue
                if daily_table_header(line.text):
                    observed_columns = ()
                reading = delimited.get(id(line))
                continuation = reading and reading.parent
                if (id(line) not in daily and not continuation) or not columns:
                    continue
                day,dow,printed = continuation[1:] if continuation else daily[id(line)]
                slots = defaultdict(list)
                for group, time in (() if continuation else _clock_groups(line, observed_columns)):
                    if id(line) in weekday_cells and any(QUALIFIED_CLOCK.fullmatch(str(w["text"])) for _,w in group):
                        continue
                    x0 = min(float(w["x0"]) for _, w in group)
                    x1 = max(float(w["x1"]) for _, w in group)
                    center = (x0 + x1) / 2
                    slot = min(range(len(columns)), key=lambda j: abs(columns[j][0]-center))
                    x, direction, number = columns[slot]
                    gap = min(abs(x-other[0]) for j,other in enumerate(columns) if j != slot)
                    if direction and abs(x-center) < .48*gap:
                        slots[slot].append((group,time))
                    elif (len(group)==1 and _repair_group(group,observed_columns)
                          and re.fullmatch(r"\d{4}0",str(group[0][1]["text"]))):
                        repaired_slot = _observed_slot(group[0][1],observed_columns,compact_left=True)
                        if repaired_slot is not None:
                            slots[repaired_slot].append((group,time))
                repairs = {}
                if reading:
                    punch_slots = [i for i, (_, direction, _) in enumerate(columns) if direction]
                    by_slot = defaultdict(list)
                    for punch in reading.punches:
                        if not punch.reason:
                            by_slot[punch_slots[punch.slot]].append(punch)
                    for slot, candidates in by_slot.items():
                        # Keep a pre-existing reading and leave competing evidence
                        # unmatched. A second token cannot choose the same cell.
                        if len(candidates) != 1 or slots[slot]:
                            continue
                        punch = candidates[0]
                        slots[slot].append(([(punch.index, line.words[punch.index])], punch.clock))
                        repairs[punch.index] = punch.normalization
                events = []
                errors = []
                counts = defaultdict(int)
                for slot,(x,direction,number) in enumerate(columns):
                    if not direction:
                        continue
                    counts[direction] += 1
                    if not slots[slot]:
                        continue
                    if len(slots[slot]) != 1:
                        errors.append("multiple clocks in punch column")
                        # A speculative suffix repair must not erase a clock
                        # already supported by this slot. The extra candidate
                        # remains unmatched in independent page evidence.
                        original = [(group, time) for group, time in slots[slot]
                                    if not _repair_group(group, observed_columns)]
                        if len(original) != 1:
                            continue
                        group,time = original[0]
                    else:
                        group,time = slots[slot][0]
                    indices = [i for i,_ in group]
                    raw = " ".join(str(w["text"]) for _,w in group)
                    slot_name = ("ent_" if direction=="E" else "usc_") + (str(counts[direction]) if not number else number.replace("i","1").replace("l","1"))
                    normalized = _repair_group(group, observed_columns)
                    normalization = repairs.get(indices[0]) or (normalized[1] if normalized else None)
                    events.append(ParsedEvent(line, day,dow,direction,time,raw,
                        "column_punches:"+slot_name, source_origin="layout_column",
                        normalized_from=raw if normalization else None,
                        normalization_kind=normalization,
                        source_slot=slot_name, source_word_start=min(indices),source_word_end=max(indices),
                        source_bbox_x0=min(float(w["x0"]) for _,w in group),
                        source_bbox_y0=min(float(w["y0"]) for _,w in group),
                        source_bbox_x1=max(float(w["x1"]) for _,w in group),
                        source_bbox_y1=max(float(w["y1"]) for _,w in group)))
                rows.append(ParsedRow(day,dow,line,tuple(events),printed_date=printed,unresolved_reason="; ".join(errors) or None))
        return tuple(rows)
