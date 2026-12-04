"""Extract only punches with an explicit textual direction."""
from dataclasses import replace
from .common import _event_word_position
import re
from .base import BaseFormatParser
from .common import explicit_events_for_line, to_row_result
from ..models import ParsedEvent
from .punch_columns import parse_time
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
                    candidate = replace(line, text=normalized, words=tuple({**w, "text": re.sub(r"(?<=\d)[.,](?=\d{2}(?!\d))", ":", str(w.get("text", "")))} for w in line.words))
                    events = explicit_events_for_line(candidate, day=day, dow=dow)
                events = tuple(replace(e, line=line,
                    event_raw=line.text[e.match_start:e.match_end],
                    event_pattern="explicit_punches:" + e.event_pattern)
                    for e in events)
                # Additional direction spellings; only associate an explicit adjacent marker.
                extra = []
                clock = r"(?:[01]?\d|2[0-3])[:.,][0-5]\d|24[:.,]00"
                marker = r"entrata|uscita|ingresso|[EU]"
                for pattern in (
                    rf"(?<!\w)(?P<kind>{marker})\s*[:=-]?\s*(?P<time>{clock})(?!\d)",
                    rf"(?<!\d)(?P<time>{clock})\s*(?P<kind>{marker})(?!\w)",
                ):
                    for match in re.finditer(pattern, line.text, re.I):
                        if any(match.start() < e.match_end and e.match_start < match.end() for e in (*events,*extra)):
                            continue
                        value = parse_time(match["time"])
                        if not value:
                            continue
                        pos = _event_word_position(line, match_start=match.start(), match_end=match.end())
                        extra.append(ParsedEvent(line,day,dow,"U" if match["kind"].lower().startswith("u") else "E",
                            value[0],match.group(),"explicit_punches:adjacent_direction",
                            match_start=match.start(),match_end=match.end(),
                            **{k:v for k,v in pos.items() if k in {"source_word_start","source_word_end","source_bbox_x0","source_bbox_y0","source_bbox_x1","source_bbox_y1"}}))
                events = tuple(sorted((*events,*extra), key=lambda e:e.match_start))
                rows.append(to_row_result(day, dow, line, events))
        return tuple(rows)
