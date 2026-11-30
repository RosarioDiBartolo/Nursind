from core.events.extraction.parsers.cartellino_classic import CartellinoClassicParser


def test_printed_slots_keep_direction_and_exclude_accounting_totals():
    words, lines = [], []
    for tokens in (
        [(10, "Data"), (32, "Turno"), (58, "Ent-1"), (87, "Usc-1"), (116, "Ent-2"), (145, "Usc-2")],
        [(10, "26"), (24, "Me!B16!"), (87, "1,08"), (116, "12,48"), (145, "19,30"), (187, "7,12!")],
        [(32, "!"), (49, "!"), (58, "1_9_,_4_6_M"), (187, "7,12!")],
        [(10, "27"), (24, "Gi!B15!"), (187, "7,12!")],
    ):
        start = len(words)
        for x, text in tokens:
            words.append(dict(text=text, word_index=len(words), x0=x, x1=x+18, y0=10, y1=20))
        lines.append(dict(text=" ".join(text for _, text in tokens), word_indices=list(range(start, len(words)))))
    doc = {"layout": {"pages": [{"page_no": 1, "lines": lines, "words": words}]}}
    events = [event for row in CartellinoClassicParser().parse_document(doc) for event in row.events]
    assert [(event.day, event.event_kind, event.event_time_hhmm) for event in events] == [
        (26, "U", "01:08"), (26, "E", "12:48"), (26, "U", "19:30"), (26, "E", "19:46"),
    ]
