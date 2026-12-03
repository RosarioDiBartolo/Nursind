"""Rank page strategies, compare independent evidence and select one interpretation."""

from dataclasses import dataclass

from .models import ParsedRow
from .parsers.base import BaseFormatParser
from .parsers.loader import load_parsers
from .punch_strategies import ExplicitMarkerStrategy, HeaderColumnStrategy
from .text_columns import TextColumnStrategy
from core.events.extraction.page_validation import PageEvidence


@dataclass(frozen=True)
class PageRoute:
    parser: BaseFormatParser
    rows: tuple[ParsedRow, ...]
    attempts: tuple[str, ...]
    candidates: int
    missing_evidence: int
    conflict: bool
    cell_candidates: int
    cell_missing: int
    validated: bool
    unresolved: bool


def route_page(page, text, preferred=None, inconsistent=None):
    evidence = PageEvidence(page, text)
    strategies = [ExplicitMarkerStrategy(), HeaderColumnStrategy(), TextColumnStrategy()]
    for parser in load_parsers():
        if parser.fallback_strategy and parser.score_document(page) <= 0:
            parser = parser.fallback_strategy()
        strategies.append(parser)
    ranked = sorted(
        strategies,
        key=lambda p: (p.parser_id != preferred, -p.score_document(page), p.priority, p.parser_id),
    )
    best = None
    attempts = []
    assignments = {}
    conflict = False
    validated = False
    for parser in ranked:
        attempts.append(parser.parser_id)
        rows = tuple(parser.parse_document(page))
        events = [event for row in rows for event in row.events]
        validation = evidence.validate(rows, events)
        for event in events:
            anchor = (event.line.line_no, "word", event.source_word_end)
            if event.source_word_end is None:
                anchor = (event.line.line_no, "char", event.match_end)
            if anchor[-1] is None:
                continue
            value = (event.day, event.day_offset, event.event_kind, event.event_time_hhmm)
            if anchor in assignments and assignments[anchor] != value:
                conflict = True
            assignments[anchor] = value
        invalid = inconsistent(rows) if inconsistent and events else 0
        quality = (
            bool(events),
            -invalid,
            -validation.missing_markers - validation.missing_cells,
            bool(rows),
            not validation.partial_table,
            not validation.unresolved,
            len(events),
        )
        if best is None or quality > best[0]:
            best = quality, parser, rows, validation
        if validation.complete and not invalid and not conflict:
            validated = True
            best = quality, parser, rows, validation
            break
    _, parser, rows, validation = best
    return PageRoute(
        parser,
        () if conflict else rows,
        tuple(attempts),
        evidence.markers.total(),
        evidence.markers.total() if conflict else validation.missing_markers,
        conflict,
        evidence.cells.total(),
        evidence.cells.total() if conflict else validation.missing_cells,
        validated,
        validation.unresolved,
    )
