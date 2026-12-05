"""Parse per-movement date cells and the vertically stacked time/direction fields."""

from collections import defaultdict
from datetime import datetime
import re
import unicodedata

from core.parsing import calendar_dow
from ..models import ParsedEvent, ParsedRow
from .base import BaseFormatParser
from .common import document_text, iter_layout_lines, iter_text_lines, _event_word_position
from .structural_rows import summary_line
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


_RECORD_DATE = re.compile(r"^\s*(?:data\s*:\s*)?(\d{1,2}/\d{1,2}/\d{4})\b", re.I)
_RECORD_CLOCK = re.compile(r"(?<![\d/])(?:[01]?\d|2[0-3])[:.,][0-5]\d(?![\d/])|(?<![\d/])24[:.,]00(?![\d/])")
_RECORD_DIRECTION = re.compile(r"\b(?:[vw]erso)\s*[:)]\s*(entrata|uscita|[EU])\b", re.I)


def _record_clocks(line):
    """Only a labelled, date-adjacent or leading clock can start a record."""
    date_match = _RECORD_DATE.match(line.text)
    matches = []
    for match in _RECORD_CLOCK.finditer(line.text):
        prefix = line.text[:match.start()]
        if (re.search(r"\bora\s*:\s*$", prefix, re.I)
                or (date_match and not prefix[date_match.end():].strip(" |!"))
                or not prefix.strip(" |!")):
            matches.append(match)
    return matches


def _clock_position(line, match):
    pos = _event_word_position(line, match_start=match.start(), match_end=match.end())
    if not line.words:
        return pos, None
    if pos.get("source_word_start") is None or pos.get("source_word_start") != pos.get("source_word_end"):
        return pos, None
    return pos, line.words[pos["source_word_start"]]


def _movement_word_close(clock, direction):
    """Physical relation for a direction inside the current movement only."""
    try:
        h = max(1., float(clock["y1"]) - float(clock["y0"]))
        dx = float(direction["x0"]) - float(clock["x0"])
        dy = float(direction["y0"]) - float(clock["y0"])
        inline = (float(direction["x0"]) >= float(clock["x1"])
                  and dx < 12*h and abs(dy) < .7*h)
        stacked = abs(dx) < 4*h and .25*h < dy < 2.7*h
        return inline or stacked
    except (KeyError, TypeError, ValueError):
        return False


def labelled_movement_rows(lines):
    """Segment labelled lists at each date and clock; preserve source anchors.

    A missing date is carried only across a positively identified blank date
    cell. No direction is borrowed across another clock or printed date.
    None means this is not a labelled movement list.
    """
    lines = list(lines)
    if not any(_RECORD_DATE.match(line.text) for line in lines):
        return None
    if not any(re.search(r"\b[vw]erso\s*[:)]", line.text, re.I) for line in lines):
        return None
    rows = []
    pending_date = None
    pending_line = None
    prior_date = None
    prior_clock = None
    current = None

    def flush():
        nonlocal current, prior_date, prior_clock
        if current is None:
            return
        line, match, day, word, pos, directions, ambiguous = current
        prior_date, prior_clock = day, word
        if (day is None or len(directions) != 1 or ambiguous or
                (line.words and word is None) or (word and word.get("movement_conflict"))):
            rows.append(ParsedRow(day.day if day else 0, "", line, (), day,
                                  "movement record: missing or ambiguous date/time/direction"))
        else:
            kind = directions[0]
            clock = parse_time(match[0])
            if not clock:
                rows.append(ParsedRow(day.day, "", line, (), day, "movement record: invalid time"))
            else:
                dow = calendar_dow(day)
                event = ParsedEvent(line, day.day, dow, kind, clock[0], match[0],
                    "movement_list:labelled_record", match_start=match.start(), match_end=match.end(),
                    source_origin="layout_column" if line.words else "text_regex", **pos)
                rows.append(ParsedRow(day.day, dow, line, (event,), day))
        current = None

    previous_line = None
    for line in lines:
        text = line.text
        if summary_line(text):
            flush()
            pending_date = pending_line = prior_date = prior_clock = None
            previous_line = line
            continue
        date_match = _RECORD_DATE.match(text)
        if date_match:
            flush()
            if pending_line is not None:
                rows.append(ParsedRow(0, "", pending_line, (), pending_date,
                                      "movement record: printed date without clock"))
            pending_line = line
            try:
                pending_date = datetime.strptime(date_match[1], "%d/%m/%Y").date()
            except ValueError:
                pending_date = None
            prior_date = prior_clock = None
        clocks = _record_clocks(line)
        if clocks:
            flush()
            match = clocks[0]
            pos, word = _clock_position(line, match)
            day = pending_date
            if pending_line is not None and pending_line is not line and word and pending_line.words:
                date_words = [w for w in pending_line.words if str(w.get("text", "")) == _RECORD_DATE.match(pending_line.text)[1]]
                if len(date_words) != 1 or date_words[0].get("movement_conflict"):
                    day = None
                else:
                    dw = date_words[0]
                    h = max(1., float(word["y1"]) - float(word["y0"]))
                    if not (float(dw["x1"]) <= float(word["x0"])
                            and -1.8*h < float(dw["y0"]) - float(word["y0"]) < h):
                        # OCR may stack a whole date cell above the clock;
                        # accept only an immediately preceding source line
                        # at a plausible vertical separation.
                        if previous_line is not pending_line or not (0 <= float(word["y0"]) - float(dw["y0"]) <= 2.5*h):
                            day = None
            if pending_line is None and word and word.get("blank_date_cell") is True and prior_clock and prior_date:
                h = max(1., float(word["y1"]) - float(word["y0"]))
                if (0 < float(word["y0"]) - float(prior_clock["y0"]) <= 6*h
                        and abs(float(word["x0"]) - float(prior_clock["x0"])) <= 3*h):
                    day = prior_date
            pending_line = pending_date = None
            current = [line, match, day, word, pos, [], len(clocks) != 1]
        if current is not None:
            anchor = current[3]
            found = []
            if anchor and line.words:
                # OCR may damage the label; require a unique printed direction
                # word at the clock's own coordinates, never a distant word.
                for w in line.words:
                    token = str(w.get("text", ""))
                    kind = _kind(token)
                    labelled = bool(_RECORD_DIRECTION.search(text) or (previous_line and re.search(
                        r"\b[vw]erso\s*[:)]\s*$", previous_line.text, re.I)))
                    if kind and (len(token.strip("()[]|:.,")) > 1 or labelled) and _movement_word_close(anchor, w):
                        if w.get("movement_conflict"):
                            current[6] = True
                        else:
                            found.append(kind)
            elif not current[0].words:
                found = [_kind(m[1]) for m in _RECORD_DIRECTION.finditer(text)]
                if (not found and previous_line and re.search(r"\b[vw]erso\s*[:)]\s*$", previous_line.text, re.I)
                        and re.fullmatch(r"\s*(entrata|uscita|[EU])\s*", text, re.I)):
                    found = [_kind(text.strip())]
            current[5].extend(found)
        previous_line = line
    flush()
    if pending_line is not None:
        rows.append(ParsedRow(0, "", pending_line, (), pending_date,
                              "movement record: printed date without clock"))
    return tuple(rows)


def has_movement_record(text):
    record = re.search(
            r"(?im)^[^\S\n]*\d{1,2}/\d{1,2}/\d{4}[^\S\n]+(?:ora[^\S\n]*:[^\S\n]*)?"
            r"\d{1,2}[:.,]\d{2}(?:[^\S\n]+|[^\S\n]*\n[^\S\n]*)"
            r"(?:entrata|uscita|[EU])\b", text)
    if record:
        return True
    return bool(re.search(r"(?im)^\s*(?:data\s*:\s*)?\d{1,2}/\d{1,2}/\d{4}\b", text)
                and re.search(r"\b[vw]erso\s*[:)]", text, re.I))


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
            rows = []
            for lines in pages.values():
                labelled = labelled_movement_rows(lines)
                rows.extend(labelled if labelled is not None else _page_rows(lines))
            return tuple(rows)
        labelled = labelled_movement_rows(iter_text_lines(document))
        if labelled is not None:
            return labelled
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
