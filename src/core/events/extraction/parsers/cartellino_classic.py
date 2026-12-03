import re

from core.events.extraction.daily_columns import DailyColumnStrategy
from core.events.extraction.parsers.common import document_text
from core.parsing import ALT_DAY_HEADER_RE, DAY_HEADER_RE, normalize_text


class CartellinoClassicParser(DailyColumnStrategy):
    parser_id = legacy_doc_format = "cartellino_classic"
    priority = 40
    fallback_strategy = DailyColumnStrategy

    def score_document(self, document: dict[str, object]) -> int:
        text = document_text(document)
        norm = normalize_text(text)
        score = -40
        if "riepilogo presenze/assenze" in norm:
            score += 120
        if "rilevazione del mese di" in norm:
            score += 80
        if "rilevazione presenze del mese" in norm and "ricon" in norm:
            score += 40
        if "totali fine mese" in norm:
            score += 40
        if "data t i m b r a t u r e o r e" in norm:
            score += 20
        if re.search(r"\b[eu]\d{3,4}(?:-[a-z])?\b", norm):
            score += 30
        short_dow = 0
        long_dow = 0
        for line in text.splitlines():
            norm_line = normalize_text(line)
            match = DAY_HEADER_RE.match(norm_line) or ALT_DAY_HEADER_RE.match(norm_line)
            if not match:
                continue
            token = match.group("dow")
            if token in {"lu", "ma", "me", "gi", "ve", "sa", "do"}:
                short_dow += 1
            else:
                long_dow += 1
        if short_dow > 0 or long_dow > 0:
            score += 20 if short_dow >= long_dow else 0
        return score
