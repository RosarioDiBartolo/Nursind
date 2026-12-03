from __future__ import annotations

from typing import Any

from .base import BaseFormatParser
from .loader import load_parsers


def resolve_parser(document: dict[str, Any]) -> BaseFormatParser:
    selected: BaseFormatParser | None = None
    best_key: tuple[int, int, str] | None = None

    for parser in load_parsers():
        score = int(parser.score_document(document))
        key = (score, -int(parser.priority), parser.parser_id)
        if best_key is None or key > best_key:
            selected = parser
            best_key = key

    if selected is None:
        raise RuntimeError("Parser resolution failed: no parser candidates available")
    return selected


def recover_unparsed_page(document, layout, page_text, evidence, primary):
    """Try another format on an untouched page, never replace accepted rows.

    Require a unique positive page-level score and independent source support
    for every proposed event. Preserve the document's original page numbering.
    """
    if not layout or len(evidence["punches"]) < 2:
        return primary, ()
    page_document = {**document,
        "document": {**document.get("document", {}), "full_text": page_text},
        "layout": {**document.get("layout", {}), "pages": [layout]}}
    ranked = sorted(((int(p.score_document(page_document)), p.parser_id, p)
                     for p in load_parsers() if p.parser_id != primary.parser_id),
                    key=lambda item: (-item[0], item[1]))
    if not ranked or ranked[0][0] <= 0 or (len(ranked) > 1 and ranked[0][0] == ranked[1][0]):
        return primary, ()
    candidate = ranked[0][2]
    try:
        rows = candidate.parse_document(page_document)
    except Exception:
        return primary, ()
    expected = {(p["line_id"], p["word_index"], p["time"], p["direction"])
                for p in evidence["punches"]}
    events = [event for row in rows for event in row.events]
    anchors = {(event.line.line_id, event.source_word_start,
                event.event_time_hhmm, event.event_kind) for event in events}
    if len(events) < 2 or len(anchors) != len(events) or not anchors <= expected:
        return primary, ()
    if any(row.line.page_no != layout.get("page_no") for row in rows):
        return primary, ()
    return candidate, rows
