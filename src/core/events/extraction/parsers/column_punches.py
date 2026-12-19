"""Read punches from semantically labelled columns, without fixed templates."""
from __future__ import annotations
import re
from collections import defaultdict
from ..models import ParsedEvent, ParsedRow
from .base import BaseFormatParser
from .punch_columns import parse_time
from .structural_rows import pages, daily_rows, daily_header, summary_regions

_LABEL = re.compile(r"(ent(?:r(?:ata)?)?|ingresso|usc(?:ita)?|[eu])([0-9]+|i|l)?[abcd]?$")
_ACCOUNT = re.compile(r"(tot(?:ale|ali)?|saldo|ore|durata|straord(?:inario)?|mensa|debito|credito|assenza|giustificativi|orario|turno|anomalie)$")
_ALIASES = {"eont1":"ent1","entwl":"ent1","entel":"ent1","entt":"ent1",
            "user":"usc1","userl":"usc1","use2":"usc2","usce2":"usc2","use72":"usc2"}

def _token(word):
    return re.sub(r"[^a-z0-9]", "", str(word.get("text", "")).lower())

def _x(word):
    return (float(word["x0"]) + float(word["x1"])) / 2

def _header(line):
    if daily_header(line.text):
        return ()
    result = []
    words = sorted(line.words, key=lambda w: float(w["x0"]))
    i = 0
    while i < len(words):
        word = words[i]
        # Inspect the source before removing punctuation: E19:53[04]-03
        # would otherwise become a numbered E column label.
        if re.match(r"^[EU]\d{1,2}[:.,]\d{2}|^[EU]\d{3,4}(?:\[|-)",
                    str(word.get("text", "")).strip(), re.I):
            i += 1
            continue
        token = _ALIASES.get(_token(word), _token(word))
        m = _LABEL.fullmatch(token)
        center = _x(word)
        if m and (len(m[1]) > 1 or m[2]):
            number = m[2]
            # Split labels, such as Ent 1. Use the label as the anchor.
            if not number and i + 1 < len(words) and re.fullmatch(r"\d+|[il]", _token(words[i+1])):
                number = _token(words[i+1])
                i += 1
            direction = "U" if m[1].startswith("u") else "E"
            result.append((center, direction, number))
        elif _ACCOUNT.fullmatch(token):
            result.append((center, None, None))
        i += 1
    punches = [x for x in result if x[1]]
    if not punches or len({p[1] for p in punches}) < 2:
        return ()
    if len({x[0] for x in result}) != len(result):
        return ()
    return tuple(sorted(result))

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

def _clock_groups(line):
    words = sorted(enumerate(line.words), key=lambda item: float(item[1]["x0"]))
    i = 0
    while i < len(words):
        index, word = words[i]
        raw = str(word.get("text", ""))
        parsed = _read(word)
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
        if parsed:
            yield group, parsed[0]
        i += 1

class ColumnPunchesEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "column_punches"
    priority = 20

    def score_document(self, document):
        return 100 if any(_header(line) for lines in pages(document) for line in lines) else 0

    def parse_document(self, document):
        rows = []
        for lines in pages(document):
            daily = {id(line):(day,dow,printed) for line, day, dow, printed in daily_rows(lines)}
            columns = ()
            summaries = summary_regions(lines)
            for line in lines:
                if id(line) in summaries:
                    columns = ()
                    continue
                found = _header(line)
                if found:
                    columns = found
                    continue
                if id(line) not in daily or not columns:
                    continue
                day,dow,printed = daily[id(line)]
                slots = defaultdict(list)
                for group, time in _clock_groups(line):
                    x0 = min(float(w["x0"]) for _, w in group)
                    x1 = max(float(w["x1"]) for _, w in group)
                    center = (x0 + x1) / 2
                    slot = min(range(len(columns)), key=lambda j: abs(columns[j][0]-center))
                    x, direction, number = columns[slot]
                    gap = min(abs(x-other[0]) for j,other in enumerate(columns) if j != slot)
                    if direction and abs(x-center) < .48*gap:
                        slots[slot].append((group,time))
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
                        continue
                    group,time = slots[slot][0]
                    indices = [i for i,_ in group]
                    raw = " ".join(str(w["text"]) for _,w in group)
                    slot_name = ("ent_" if direction=="E" else "usc_") + (str(counts[direction]) if not number else number.replace("i","1").replace("l","1"))
                    events.append(ParsedEvent(line, day,dow,direction,time,raw,
                        "column_punches:"+slot_name, source_origin="layout_column",
                        source_slot=slot_name, source_word_start=min(indices),source_word_end=max(indices),
                        source_bbox_x0=min(float(w["x0"]) for _,w in group),
                        source_bbox_y0=min(float(w["y0"]) for _,w in group),
                        source_bbox_x1=max(float(w["x1"]) for _,w in group),
                        source_bbox_y1=max(float(w["y1"]) for _,w in group)))
                rows.append(ParsedRow(day,dow,line,tuple(events),printed_date=printed,unresolved_reason="; ".join(errors) or None))
        return tuple(rows)
