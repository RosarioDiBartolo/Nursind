"""Compare proposed punches with the source markers and physical table cells."""

import re
from dataclasses import dataclass

from core.events.extraction.parsers.common import iter_preferred_lines
from core.events.extraction.row_features import row_date

from core.events.extraction.table_evidence import marked_clocks, unmarked_cells, unrecognized_table


@dataclass(frozen=True)
class Coverage:
    missing_markers: int
    missing_cells: int
    partial_table: bool
    unresolved: bool
    complete: bool


class PageEvidence:
    def __init__(self, page, text):
        self.text = text
        self.markers = marked_clocks(text)
        self.cells = unmarked_cells(page)
        self.undirected_lines = set()
        for line in iter_preferred_lines(page):
            # A daily row followed only by several bare clocks needs source
            # columns to distinguish punches from durations.
            if row_date(line) and re.search(r"(?:\s+\d{1,2}:\d{2}){2,}\s*$", line.text):
                self.undirected_lines.add(line.line_no)

    def validate(self, rows, events):
        markers = self.markers.copy()
        cells = self.cells.copy()
        unsupported = 0
        for event in events:
            marker = (event.line.text, event.event_kind, event.event_time_hhmm)
            supported = markers[marker] > 0
            if supported:
                markers[marker] -= 1
            for kind in (event.event_kind, None):
                position = ("word", event.source_word_end) if event.source_word_end is not None else ("char", event.match_start)
                key = (event.line.line_no, position, kind, event.event_time_hhmm)
                if cells[key] > 0:
                    cells[key] -= 1
                    supported = True
                    break
            if not supported:
                unsupported += 1
        partial = unrecognized_table(self.text, recognized_lines={row.line.text for row in rows})
        accounted = {e.line.line_no for e in events}
        unresolved = any(row.unresolved_reason for row in rows) or bool(self.undirected_lines - accounted)
        missing_markers = markers.total()
        missing_cells = cells.total()
        complete = bool(events) and not any(
            (missing_markers, missing_cells, unsupported, partial, unresolved)
        )
        return Coverage(missing_markers, missing_cells, partial, unresolved, complete)
