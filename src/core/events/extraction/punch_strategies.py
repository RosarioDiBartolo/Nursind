"""Punch strategies for pages with previously unseen titles."""

from collections import defaultdict
import re

from .models import ParsedEvent, ParsedRow
from .parsers.base import BaseFormatParser
from .parsers.common import document_text, explicit_events_for_line, iter_preferred_lines
from .parsers.punch_columns import parse_time
from .row_features import labelled_columns, printed_range, row_date


def corroborated(event):
    words = event.line.words
    if not any("confidence" in word for word in words):
        return True
    if event.source_word_start is None or event.source_word_end is None:
        return False
    source = words[event.source_word_start : event.source_word_end + 1]
    if source and min(w.get("confidence", 0) for w in source) >= 85:
        return True
    # A separately printed occurrence can confirm a weak clock reading.
    remaining = event.line.text[event.match_end :]
    return bool(re.search(r"(?<!\d)" + re.escape(event.event_time_hhmm) + r"(?!\d)", remaining))


class ExplicitMarkerStrategy(BaseFormatParser):
    parser_id = legacy_doc_format = "explicit_markers"
    repair_ocr = False

    def score_document(self, document):
        return 0

    def parse_document(self, document):
        rows = []
        period = printed_range(document_text(document))
        bounds = None
        for line in iter_preferred_lines(document):
            headings = {word["text"].lower(): word for word in line.words}
            if "transiti" in headings and "lavorato" in headings:
                bounds = headings["transiti"]["x0"] - 4, headings["lavorato"]["x0"]
            day_info = row_date(line)
            if not day_info:
                continue
            day, dow, stamp = day_info
            events = explicit_events_for_line(line, day=day, dow=dow, repair_ocr=self.repair_ocr)
            if bounds:
                events = tuple(
                    e
                    for e in events
                    if e.source_bbox_x0 is not None
                    and bounds[0] <= e.source_bbox_x0 <= e.source_bbox_x1 <= bounds[1]
                )
            if events:
                in_range = not (stamp and period) or period[0] <= stamp <= period[1]
                accepted = tuple(e for e in events if in_range and corroborated(e))
                rows.append(
                    ParsedRow(
                        day,
                        dow,
                        line,
                        accepted,
                        stamp,
                        "data o lettura OCR da verificare" if len(accepted) < len(events) else None,
                    )
                )
        return tuple(rows)


class OCRRepairStrategy(ExplicitMarkerStrategy):
    """Use the shared offset-preserving repairs only inside marked punches."""
    parser_id = legacy_doc_format = "ocr_markers"
    repair_ocr = True


class HeaderColumnStrategy(BaseFormatParser):
    parser_id = legacy_doc_format = "header_columns"

    def score_document(self, document):
        return 0

    def parse_document(self, document):
        columns = ()
        rows = []
        for line in iter_preferred_lines(document):
            info = row_date(line)
            if not info:
                header = labelled_columns(line)
                if header:
                    columns = header
                continue
            if not columns:
                continue
            day, dow, stamp = info
            slots = defaultdict(list)
            for index, word in enumerate(line.words):
                time = parse_time(word["text"])
                if time is None:
                    continue
                x = (word["x0"] + word["x1"]) / 2
                for slot, column in enumerate(columns):
                    if abs(x - column.position) < column.tolerance:
                        slots[slot].append((index, word, time[0]))
            events = []
            ambiguous = False
            for slot, matches in slots.items():
                if len(matches) != 1:
                    ambiguous = True
                    continue
                index, word, time = matches[0]
                events.append(
                    ParsedEvent(
                        line,
                        day,
                        dow,
                        columns[slot].kind,
                        time,
                        word["text"],
                        "labelled_column",
                        source_origin="layout_column",
                        source_slot=str(slot + 1),
                        source_word_start=index,
                        source_word_end=index,
                        source_bbox_x0=word["x0"],
                        source_bbox_y0=word["y0"],
                        source_bbox_x1=word["x1"],
                        source_bbox_y1=word["y1"],
                    )
                )
            rows.append(
                ParsedRow(
                    day,
                    dow,
                    line,
                    tuple(events),
                    stamp,
                    "orari concorrenti nella stessa colonna" if ambiguous else None,
                )
            )
        return tuple(rows)
