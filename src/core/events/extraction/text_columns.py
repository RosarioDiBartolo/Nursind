"""Read separated or fixed-width text cells under explicitly printed headings."""

import re
from .models import ParsedEvent, ParsedRow
from .parsers.base import BaseFormatParser
from .parsers.common import iter_preferred_lines
from .parsers.punch_columns import parse_time
from .row_features import row_date


_HEADER = re.compile(r"(entrata|ingresso|ent|uscita|usc|e|u)(?:[ -]?\d+)?", re.I)


def cells(text, separator):
    pattern = rf"[^{re.escape(separator)}]+" if separator else r"\S+(?: (?! )\S+)*"
    for match in re.finditer(pattern, text):
        value = match[0].strip()
        if value:
            column = text.count(separator, 0, match.start()) if separator else match.start()
            yield column, match.start() + len(match[0]) - len(match[0].lstrip()), value


def heading_columns(text):
    separator = next((s for s in ("|", ";", "\t") if s in text), None)
    labels = {
        pos: ("U" if label.lower().startswith("u") else "E")
        for pos, _, label in cells(text, separator)
        if _HEADER.fullmatch(label)
    }
    if set(labels.values()) == {"E", "U"}:
        return labels, separator
    return None


class TextColumnStrategy(BaseFormatParser):
    parser_id = legacy_doc_format = "text_columns"

    def score_document(self, document):
        return 0

    def parse_document(self, document):
        columns = {}
        separator = None
        rows = []
        for line in iter_preferred_lines(document):
            info = row_date(line)
            if not info:
                heading = heading_columns(line.text)
                if heading:
                    columns, separator = heading
                continue
            if not columns:
                continue
            day, dow, stamp = info
            events = []
            unresolved = False
            for pos, start, text in cells(line.text, separator):
                if pos not in columns:
                    continue
                time = parse_time(text)
                if not time:
                    unresolved |= any(char.isdigit() for char in text)
                    continue
                events.append(
                    ParsedEvent(
                        line,
                        day,
                        dow,
                        columns[pos],
                        time[0],
                        text,
                        "text_column",
                        match_start=start,
                        match_end=start + len(text),
                        source_origin="text_column",
                        source_slot=str(pos),
                    )
                )
            rows.append(
                ParsedRow(
                    day,
                    dow,
                    line,
                    tuple(events),
                    stamp,
                    "cella oraria ambigua" if unresolved else None,
                )
            )
        return tuple(rows)
