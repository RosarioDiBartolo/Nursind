import re

from core.events.extraction.numbered_columns import NumberedColumnStrategy
from core.events.extraction.parsers.common import document_text
from core.parsing import normalize_text


class CartellinoUnicoParser(NumberedColumnStrategy):
    parser_id = "cartellino_unico"
    legacy_doc_format = "cartellino_classic"
    priority = 10
    fallback_strategy = NumberedColumnStrategy

    def score_document(self, document: dict[str, object]) -> int:
        text = document_text(document)
        norm = normalize_text(text)
        score = -100
        if "stampa cartellino esteso" in norm and "giorno timbrature tot." in norm:
            score += 200
        if "cartellino unico" in norm:
            score += 160
        if "giorno orario anomalie ent 1 usc 1" in norm:
            score += 80
        if "data e ora stampa" in norm:
            score += 20
        if re.search(r"\bent\W*1\(a\).*?usc\W*1\(b\).*?ent\W*2\(c\).*?usc\W*2\(d\)", norm):
            score += 240
        if re.search(r"giorno\s+orario\s+anomalie\W+ent\W*[i1]?\W+_?usc", norm):
            score += 160
        return score
