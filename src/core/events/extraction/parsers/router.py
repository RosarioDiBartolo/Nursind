from __future__ import annotations

from typing import Any
import logging

from .base import BaseFormatParser
from .loader import load_parsers

logger = logging.getLogger(__name__)


def resolve_parser(document: dict[str, Any]) -> BaseFormatParser:
    selected: BaseFormatParser | None = None
    best_key: tuple[int, int, str] | None = None

    for parser in load_parsers():
        try:
            score = int(parser.score_document(document))
        except Exception:
            logger.exception("Parser score failed for %s", parser.parser_id)
            continue
        key = (score, -int(parser.priority), parser.parser_id)
        if best_key is None or key > best_key:
            selected = parser
            best_key = key

    if selected is None:
        raise RuntimeError("Parser resolution failed: no parser candidates available")
    return selected


def page_document(document, layout, page_text):
    """Preserve source identity and original page number in a scoped payload."""
    return {**document,
            "document": {**document.get("document", {}), "full_text": page_text},
            "layout": {**document.get("layout", {}), "pages": [layout]}}


def recover_unparsed_page(document, layout, page_text, evidence, primary):
    """Try another format on an untouched page, never replace accepted rows.

    Require a unique positive page-level score and independent source support
    for every proposed event. Preserve the document's original page numbering.
    """
    if not layout or len(evidence["punches"]) < 2:
        return primary, ()
    scoped = page_document(document, layout, page_text)
    ranked = []
    for parser in load_parsers():
        if parser.parser_id == primary.parser_id:
            continue
        try:
            ranked.append((int(parser.score_document(scoped)), parser.parser_id, parser))
        except Exception:
            logger.exception("Page score failed for %s", parser.parser_id)
    ranked.sort(key=lambda item: (-item[0], item[1]))
    if not ranked or ranked[0][0] <= 0 or (len(ranked) > 1 and ranked[0][0] == ranked[1][0]):
        return primary, ()
    candidate = ranked[0][2]
    try:
        rows = candidate.parse_document(scoped)
    except Exception:
        return primary, ()
    expected = {(p["line_id"], p["word_index"], p["time"], p["direction"])
                for p in evidence["punches"]}
    events = [event for row in rows for event in row.events]
    used = set()
    for event in events:
        start = event.source_word_start
        end = event.source_word_end if event.source_word_end is not None else start
        matches = [anchor for anchor in expected if start is not None and end is not None
                   and anchor[0] == event.line.line_id and start <= anchor[1] <= end
                   and anchor[2:] == (event.event_time_hhmm, event.event_kind)]
        if len(matches) != 1 or matches[0] in used:
            return primary, ()
        used.add(matches[0])
    if len(events) < 2:
        return primary, ()
    if any(row.line.page_no != layout.get("page_no") for row in rows):
        return primary, ()
    return candidate, rows
