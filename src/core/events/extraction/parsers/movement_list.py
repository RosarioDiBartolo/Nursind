"""Parse per-movement date cells and the vertically stacked time/direction fields."""

from collections import defaultdict
from datetime import datetime
import re
import unicodedata

from core.parsing import calendar_dow
from ..models import ParsedEvent, ParsedRow
from .base import BaseFormatParser
from .common import document_text, iter_layout_lines, iter_text_lines
from .punch_columns import parse_time


def _kind(text):
    token = unicodedata.normalize("NFKD", text.lower()).encode("ascii", "ignore").decode()
    return {"entrata": "E", "uscita": "U", "e": "E", "u": "U"}.get(token.strip("()[]|:.,"))


def _page_rows(lines):
    words = [(line, i, w) for line in lines for i, w in enumerate(line.words)]
    dates = [w for _, _, w in words if "/" in w["text"] and any(c.isdigit() for c in w["text"])]
    clocks = [(line, i, w) for line, i, w in words if parse_time(w["text"])]
    directions = []
    for line, _, word in words:
        kind = _kind(word["text"])
        if not kind:
            continue
        duplicate = next(
            (
                i
                for i, (_, prior) in enumerate(directions)
                if _kind(prior["text"]) == kind
                and all(abs(prior[key] - word[key]) <= 1 for key in ("x0", "y0", "x1", "y1"))
            ),
            None,
        )
        if duplicate is None:
            directions.append((line, word))
        elif word.get("movement_recovery"):
            directions[duplicate] = (line, word)
    used = set()
    previous_date = previous_y = None
    for line, index, clock in sorted(clocks, key=lambda item: item[2]["y0"]):
        x, y = clock["x0"], clock["y0"]
        height = max(1, clock["y1"] - y)
        near_dates = [
            d
            for d in dates
            if x - 18 * height < d["x0"] and d["x1"] < x and -1.8 * height < d["y0"] - y < height
        ]
        inline = [
            w
            for _, w in directions
            if 0 <= w["x0"] - clock["x1"] < 10 * height
            and abs((w["y0"] + w["y1"] - y - clock["y1"]) / 2) < 0.65 * height
        ]
        stacked = [
            w
            for _, w in directions
            if -4 * height < w["x0"] - x < 4 * height
            and 0.35 * height < w["y0"] - y < 2.7 * height
        ]
        candidates = inline or stacked
        if len(candidates) == 1 and not inline:
            direction = candidates[0]
            competing = [
                w
                for _, _, w in clocks
                if w is not clock
                and abs(w["x0"] - x) < 3 * height
                and 0.35 * height < direction["y0"] - w["y0"] < 2.7 * height
            ]
            if competing:
                candidates = []
        day = None
        if len(near_dates) == 1 and not near_dates[0].get("movement_conflict"):
            try:
                day = datetime.strptime(near_dates[0]["text"], "%d/%m/%Y").date()
            except ValueError:
                pass
        elif not near_dates and clock.get("blank_date_cell") and previous_y is not None:
            if 0 < y - previous_y < 5.5 * height and not any(
                previous_y + height < d["y0"] < y for d in dates
            ):
                day = previous_date
        previous_date, previous_y = day, y
        reason = None
        if len(candidates) != 1 or candidates[0]["word_index"] in used:
            reason = "verso assente o ambiguo"
        else:
            used.add(candidates[0]["word_index"])
            if candidates[0].get("movement_conflict") or clock.get("movement_conflict"):
                reason = "letture OCR discordanti"
        if not day:
            reason = "data assente o ambigua"
        if reason:
            yield ParsedRow(day.day if day else 0, "", line, (), day, reason)
            continue
        direction = candidates[0]
        dow = calendar_dow(day)
        event = ParsedEvent(
            line,
            day.day,
            dow,
            _kind(direction["text"]),
            parse_time(clock["text"])[0],
            f"{day:%d/%m/%Y} {clock['text']} {direction['text']}",
            "movement_list:time_direction",
            source_origin="layout_column",
            source_word_start=index,
            source_word_end=index,
            source_bbox_x0=x,
            source_bbox_y0=y,
            source_bbox_x1=clock["x1"],
            source_bbox_y1=clock["y1"],
        )
        yield ParsedRow(day.day, dow, line, (event,), day)
    for line, word in directions:
        if word["word_index"] not in used:
            yield ParsedRow(0, "", line, (), unresolved_reason="verso senza ora associata")


def has_movement_record(text):
    record = re.search(
            r"(?im)^[^\S\n]*\d{1,2}/\d{1,2}/\d{4}[^\S\n]+(?:ora[^\S\n]*:[^\S\n]*)?"
            r"\d{1,2}[:.,]\d{2}(?:[^\S\n]+|[^\S\n]*\n[^\S\n]*)"
            r"(?:entrata|uscita|[EU])\b", text)
    return bool(record)


class MovementListEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "movement_list"
    priority = 30

    def score_document(self, document):
        # Require at least one dated movement-shaped line, not merely a
        # print date somewhere in a monthly attendance table.
        text = document_text(document)
        # Require the date, clock and direction in a single visual record.
        # A print timestamp and E/U elsewhere on the page are independent.
        return 100 if has_movement_record(text) else 0

    def parse_document(self, document):
        pages = defaultdict(list)
        for line in iter_layout_lines(document):
            pages[line.page_no].append(line)
        if pages:
            return tuple(row for lines in pages.values() for row in _page_rows(lines))
        rows = []
        pattern = re.compile(r"^\s*(\d{1,2}/\d{1,2}/\d{4})\s+(\d{1,2}[:.,]\d{2})\s+(entrata|uscita|E|U)\b", re.I)
        for line in iter_text_lines(document):
            m = pattern.match(line.text)
            if not m:
                continue
            try:
                day = datetime.strptime(m[1], "%d/%m/%Y").date()
            except ValueError:
                continue
            clock = parse_time(m[2])
            if not clock:
                continue
            kind = "E" if m[3].lower() in {"e", "entrata"} else "U"
            dow = calendar_dow(day)
            event = ParsedEvent(line, day.day, dow, kind, clock[0], m[2],
                                "movement_list:date_time_direction",
                                match_start=m.start(2), match_end=m.end(2))
            rows.append(ParsedRow(day.day, dow, line, (event,), day))
        return tuple(rows)
