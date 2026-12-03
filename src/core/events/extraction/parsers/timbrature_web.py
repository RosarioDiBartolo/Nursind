from __future__ import annotations

import re

from core.parsing import normalize_text

from .base import BaseFormatParser
from core.events.extraction.parsers.common import document_text, marked_daily_rows


class TimbratureWebParser(BaseFormatParser):
    parser_id = "timbrature_web"
    legacy_doc_format = "timbrature_web"
    priority = 30

    def score_document(self, document: dict[str, object]) -> int:
        text = document_text(document)
        norm = normalize_text(text)
        score = -20
        if "elenco timbrature" in norm:
            score += 120
        if "data ent usc" in norm:
            score += 40
        if re.search(r"\b[eu]\s*[0-2]?\d:[0-5]\d", norm):
            score += 20
        return score

    def parse_document(self, document: dict[str, object]):
        return marked_daily_rows(document)
