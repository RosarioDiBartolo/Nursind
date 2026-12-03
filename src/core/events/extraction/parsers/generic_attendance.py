"""Low-priority deterministic profile for unfamiliar attendance layouts.

Only accept days with a corroborating printed attendance period and either
explicit directions or a complete sequence of numbered punch columns.
"""
from datetime import date
from dataclasses import replace
from collections import defaultdict
from core.parsing import calendar_dow, infer_year_month_from_text, parse_day_header
from .base import BaseFormatParser
from .common import iter_layout_lines, explicit_events_for_line, to_row_result
from .punch_columns import ocr_columns, column_events

class GenericAttendanceParser(BaseFormatParser):
    parser_id = "generic_attendance"
    legacy_doc_format = "generic_attendance"
    priority = 1000

    def score_document(self, document):
        rows = self.parse_document(document)
        supported = [row for row in rows if row.events]
        return 15 if len(supported) >= 3 else -10000

    def parse_document(self, document):
        pages = defaultdict(list)
        for line in iter_layout_lines(document):
            pages[line.page_no].append(line)
        result = []
        for lines in pages.values():
            # Never infer the period from a footer/print date.
            titles = [line.text for line in lines[:12]
                      if any(marker in line.text.lower()
                             for marker in ("mese", "periodo", "presenze", "cartellino"))]
            year, month = infer_year_month_from_text("\n".join(titles))
            if year is None or month is None:
                continue
            columns = ()
            rows = []
            for line in lines:
                detected = ocr_columns(line, variable_count=True)
                if detected:
                    columns = detected
                    continue
                header = parse_day_header(line.text)
                if not header:
                    continue
                day, dow = header
                try:
                    if calendar_dow(date(year, month, day)) != dow:
                        continue
                except ValueError:
                    continue
                explicit = explicit_events_for_line(line, day=day, dow=dow)
                positional = column_events(parser_id=self.parser_id, day=day, dow=dow,
                                           line=line, columns=columns, centered=True,
                                           roll_overnight=False) if columns else ()
                # Explicit and positional interpretations must agree where
                # they share a source. Do not silently fill missing directions.
                if explicit and positional:
                    a = {(e.event_kind, e.event_time_hhmm) for e in explicit}
                    b = {(e.event_kind, e.event_time_hhmm) for e in positional}
                    if a != b:
                        continue
                events = explicit or positional
                rows.append(replace(to_row_result(day, dow, line, events), printed_date=date(year, month, day)))
            if sum(bool(row.events) for row in rows) >= 3:
                result.extend(rows)
        return tuple(result)
