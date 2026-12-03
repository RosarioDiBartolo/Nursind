from __future__ import annotations

import re

from core.parsing import normalize_text, parse_day_header

from core.events.extraction.parsers.punch_columns import column_events, ocr_columns
from core.events.extraction.parsers.base import BaseFormatParser
from core.events.extraction.parsers.common import (
    explicit_punch_row,
    iter_preferred_lines,
    to_row_result,
)


class NumberedColumnStrategy(BaseFormatParser):
    parser_id = "numbered_columns"
    legacy_doc_format = "cartellino_classic"
    _SIX_PAIR_HEADER = re.compile(
        r"\bgiorno\s+orario\s+anomalie\s+"
        + r"\s+".join(f"ent {index} usc {index}" for index in range(1, 7))
        + r"\b"
    )

    def score_document(self, document):
        return 0

    def parse_document(self, document: dict[str, object]):
        lines = iter_preferred_lines(document)
        page_columns = {}
        centered_pages = set()
        for line in lines:
            if not self._SIX_PAIR_HEADER.search(normalize_text(line.text)):
                if re.search(r"(?:ent\W*[i1]|usc\W*[i1])", line.text, re.I):
                    positions = ocr_columns(line)
                    if positions:
                        page_columns[line.page_no] = positions
                        centered_pages.add(line.page_no)
                continue
            columns = tuple(
                float(word["x0"])
                for word in line.words
                if str(word["text"]).lower() in {"ent", "usc"}
            )
            if len(columns) == 12 and all(
                left < right for left, right in zip(columns, columns[1:])
            ):
                page_columns[line.page_no] = columns
                centered_pages.discard(line.page_no)
        rows = []
        for line in lines:
            if not line.text.strip():
                continue
            header = parse_day_header(line.text)
            if header is None:
                continue
            day, dow = header
            if line.page_no in page_columns:
                events = column_events(
                    parser_id=self.parser_id,
                    day=day, dow=dow, line=line, columns=page_columns[line.page_no],
                    centered=line.page_no in centered_pages,
                )
                rows.append(to_row_result(day, dow, line, events))
            else:
                rows.append(explicit_punch_row(line, day, dow))
        return tuple(rows)
