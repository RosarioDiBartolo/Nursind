"""Extract only punches with an explicit textual direction."""
from dataclasses import replace
import re
from .base import BaseFormatParser
from .common import explicit_events_for_line, to_row_result
from .structural_rows import pages, daily_rows

class ExplicitPunchesEngine(BaseFormatParser):
    parser_id = legacy_doc_format = "explicit_punches"
    priority = 10

    def score_document(self, document):
        return 100 if any(row.events for row in self.parse_document(document)) else 0

    def parse_document(self, document):
        rows = []
        for lines in pages(document):
            for line, day, dow in daily_rows(lines):
                events = explicit_events_for_line(line, day=day, dow=dow)
                # Same-length separator normalization keeps source offsets intact.
                normalized = re.sub(r"(?<=\d)[.,](?=\d{2}(?!\d))", ":", line.text)
                if normalized != line.text:
                    candidate = replace(line, text=normalized)
                    events = explicit_events_for_line(candidate, day=day, dow=dow)
                events = tuple(replace(e, line=line,
                    event_raw=line.text[e.match_start:e.match_end],
                    event_pattern="explicit_punches:" + e.event_pattern)
                    for e in events)
                rows.append(to_row_result(day, dow, line, events))
        return tuple(rows)
