from __future__ import annotations

from typing import Any
import logging

from .base import BaseFormatParser
from .loader import load_parsers

logger = logging.getLogger(__name__)


def resolve_parser(document: dict[str, Any]) -> BaseFormatParser:
    """Representative engine for diagnostics only; production reconciles all three per page."""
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

