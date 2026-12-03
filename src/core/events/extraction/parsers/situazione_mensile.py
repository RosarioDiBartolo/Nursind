from __future__ import annotations

from core.events.extraction.punch_strategies import OCRRepairStrategy
from core.parsing import normalize_text

from .base import BaseFormatParser
from core.events.extraction.parsers.common import document_text, marked_daily_rows


class SituazioneMensileParser(BaseFormatParser):
    fallback_strategy = OCRRepairStrategy
    parser_id = "situazione_mensile"
    legacy_doc_format = "situazione_mensile"
    priority = 50

    def score_document(self, document: dict[str, object]) -> int:
        text = document_text(document)
        norm = normalize_text(text)
        score = -100
        if "situazione mensile presenze" in norm:
            score += 140
        if "totali mensili nel mese di" in norm:
            score += 20
        return score

    def parse_document(self, document: dict[str, object]):
        return marked_daily_rows(document, repair_ocr=True)
