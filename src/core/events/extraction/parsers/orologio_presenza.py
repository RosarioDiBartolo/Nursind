import re

from core.events.extraction.movement_list import MovementListStrategy, _page_rows as _page_rows
from core.events.extraction.parsers.common import document_text


class OrologioPresenzaParser(MovementListStrategy):
    fallback_strategy = MovementListStrategy
    parser_id = legacy_doc_format = "orologio_presenza"

    def score_document(self, document):
        text = document_text(document).lower()
        if re.search(r"orologio\s+presenza", text) and "verso" in text and "ora" in text:
            return 180
        return -10000
