from typing import Any

from core.events.extraction.ocr_columns import OCRColumnStrategy
from core.events.extraction.parsers.common import document_text, explicit_punch_row, iter_text_lines
from core.parsing import normalize_text, parse_day_header


class CartellinoOcrParser(OCRColumnStrategy):
    parser_id = "cartellino_ocr"
    legacy_doc_format = "cartellino_classic"
    priority = 20
    fallback_strategy = OCRColumnStrategy

    def score_document(self, document: dict[str, Any]) -> int:
        text = document_text(document)
        norm = normalize_text(text)
        score = -100
        if "data t i m b r a t u r e o r e" in norm:
            score += 160
        if "r r i i l l e e v v a a z z i i o o n n e e" in norm:
            score += 160
        if "rr ii ll ee vv aa zz ii oo nn ee pp rr ee ss ee nn zz ee" in norm:
            score += 120
        elif "rr ii ll ee vv aa zz ii oo nn ee" in norm:
            score += 80
        if norm.count(" ! ") >= 8:
            score += 20
        return score

    def parse_document(self, document: dict[str, Any]):
        layout_rows = self._parse_layout_document(document)
        if layout_rows:
            return layout_rows
        return self._parse_text_document(document)

    def _parse_text_document(self, document: dict[str, Any]):
        rows = []
        for line in iter_text_lines(document):
            if not line.text.strip():
                continue
            header = parse_day_header(line.text)
            if header is None:
                continue
            day, dow = header
            rows.append(explicit_punch_row(line, day, dow))
        return tuple(rows)
