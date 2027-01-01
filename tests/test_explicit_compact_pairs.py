"""Compact OCR pairs must be recoverable without changing subsequent header interpretation."""

from pathlib import Path

import pytest

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.parsers.common import iter_preferred_lines
from core.events.extraction.parsers.printed_day_lanes import compact_pair_rows
from core.events.extraction.parsers.structural_rows import daily_rows
from core.semantic.parser_compatibility import SELECTORS
from test_structural_engines import document


def grid():
    rows = [
        list(zip(range(5, 245, 40), "Rilevazione del mese di ottobre 2024".split(), strict=True)),
        [(6, "G"), (60, "Timbrature"), (200, "Giustificativi"), (300, "Ore")],
        [(5, "a"), (23, "01"), (60, "E0710"), (98, "U1320"), (300, "06.10")],
        [(5, "e"), (23, "02"), (60, "E0901"), (98, "U1814"), (300, "09.13")],
        [(5, "i"), (23, "03"), (60, "E14:10"), (98, "U21:10")],
        [(5, "e"), (23, "04")],
        [(12, "Saldo"), (40, "mese"), (300, "18.25")],
    ]
    doc = document(rows, title="")
    layout = doc["layout"]["pages"][0]
    for w in layout["words"]:
        w["confidence"] = 99
    return doc


def witnesses(doc):
    lines = list(iter_preferred_lines(doc))
    dates = {id(l): (day, dow, printed) for l, day, dow, printed in daily_rows(lines)}
    matches = compact_pair_rows(lines, dates)
    return [l.line_id for l in lines if id(l) in matches]


def replay(doc):
    _, events, pages, *_ = parse_document_pages(
        document=doc, source_context={"source_doc_json": "frozen.json"},
        source_path=Path("frozen.json"), max_unmatched_examples_per_file=0)
    assert pages[0]["quality_state"] != "PARSER_ERROR"
    return events


def test_compact_pair_retains_independent_rows():
    doc = grid()
    assert SELECTORS["printed_punch_lanes.v1"](doc["layout"]["pages"][0])
    assert witnesses(doc) == ["p1_l3", "p1_l4"]
    events = replay(doc)
    assert [(e["event_ts"][:10], e["event_kind"], e["event_time_hhmm"]) for e in events] == [
        ("2024-10-01", "E", "07:10"), ("2024-10-01", "U", "13:20"),
        ("2024-10-02", "E", "09:01"), ("2024-10-02", "U", "18:14"),
        ("2024-10-03", "E", "14:10"), ("2024-10-03", "U", "21:10"),
    ]
    assert len({e["event_id"] for e in events}) == 6


@pytest.mark.parametrize("old,new", [
    ("Timbrature", "Causali"), ("Giustificativi", "Totali"), ("Saldo", "Ore"),
    ("2024", "Anno"), ("ottobre", "novembre"), ("01", "02"), ("a", "i"),
    ("E0710", "U0710"), ("U1320", "E1320"), ("E0710", "E710"),
    ("E0710", "E0760"), ("E0710", "E2400"), ("E0710", "0710"),
    ("06.10", "U0610"), ("06.10", "E"), ("U1320", "U1320-11"),
])
def test_compact_pairs_need_two_clean_rows(old, new):
    doc = grid()
    page = doc["layout"]["pages"][0]
    w, = [w for w in page["words"] if w["text"] == old]
    w["text"] = new
    for line in page["lines"]:
        if w["word_index"] in line["word_indices"]:
            line["text"] = " ".join(page["words"][j]["text"] for j in line["word_indices"])
    assert not witnesses(doc)


@pytest.mark.parametrize("word,fields", [
    ("E0710", dict(confidence=89)), ("U1320", dict(confidence=None)),
    ("01", dict(confidence=0)), ("ottobre", dict(confidence=42)),
    ("Giustificativi", dict(confidence=15)), ("U1320", dict(x0=220, x1=230)),
    ("E0710", dict(y0=91, y1=103)), ("01", dict(x0=85, x1=95)),
    ("U1320", dict(x0=45, x1=55)),
])
def test_compact_pairs_need_bound_confident_words(word, fields):
    doc = grid()
    cell, = [w for w in doc["layout"]["pages"][0]["words"] if w["text"] == word]
    cell.update(fields)
    assert not witnesses(doc)


def test_existing_event_ids_survive_compact_recovery(monkeypatch):
    from core.events.extraction.parsers import explicit_punches

    with monkeypatch.context() as patch:
        patch.setattr(explicit_punches, "compact_pair_rows", lambda lines, daily: set())
        before = replay(grid())
    after = replay(grid())
    assert len(before) == 2 and all(e in after for e in before)
