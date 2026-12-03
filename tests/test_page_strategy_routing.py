import json
from pathlib import Path

from core.events.extraction import page_analysis
from core.events.extraction.page_checkpoint import PageCheckpoint
from core.pdf import group_words_into_lines


def layout(number, lines):
    words = []
    for y, line in enumerate(lines, start=1):
        for token, x in line:
            words.append(
                dict(text=token, x0=x, x1=x + 14, y0=y * 20, y1=y * 20 + 8, word_index=len(words))
            )
    return dict(
        page_no=number,
        width=600,
        height=800,
        words=words,
        lines=group_words_into_lines(words, page_index=number, y_tolerance=3),
    )


def test_unknown_mixed_layouts_resume_without_parsing(tmp_path, monkeypatch):
    first = layout(
        1,
        [
            [("Data", 10), ("Uscita", 160), ("Entrata", 220), ("Totale", 290)],
            [("11/02/2024", 10), ("18:03", 160), ("07:01", 220), ("10:00", 290)],
        ],
    )
    second = layout(2, [[("12/02/2024", 10), ("U14:11", 100)]])
    doc = {"layout": {"pages": [first, second]}, "document": {"page_count": 2}}
    kw = dict(
        document=doc,
        source_context={"source_doc_json": "fixture", "source_employee": "Test"},
        source_path=Path("unknown.pdf"),
        max_unmatched_examples_per_file=2,
    )
    store = PageCheckpoint(tmp_path / "events.sqlite")
    try:
        original = page_analysis.parse_document_pages(**kw, checkpoint=store)
        assert [(e["event_kind"], e["event_time_hhmm"]) for e in original[1]] == [
            ("U", "18:03"),
            ("E", "07:01"),
            ("U", "14:11"),
        ]
        assert [p["parser_id"] for p in original[2]] == ["header_columns", "explicit_markers"]
        monkeypatch.setattr(
            page_analysis, "_parse_page", lambda *a: (_ for _ in ()).throw(AssertionError())
        )
        assert json.dumps(original) == json.dumps(
            page_analysis.parse_document_pages(**kw, checkpoint=store)
        )
    finally:
        store.close()

def test_text_cells_keep_slot_direction_and_ignore_total():
    from dataclasses import replace
    from core.events.extraction.models import DocumentPage
    from core.events.extraction.page_validation import PageEvidence
    from core.events.extraction.page_router import route_page

    text = "Data;Entrata;Uscita;Totale\n12/02/2024;08:00;08:00;08:00"
    page = DocumentPage(1, text, None).parser_input()
    route = route_page(page, text, preferred="explicit_markers")
    assert route.attempts[0] == "explicit_markers"
    assert route.parser.parser_id == "text_columns"
    assert route.validated and route.cell_candidates == 2
    first, second = route.rows[0].events
    validation = PageEvidence(page, text).validate(route.rows, [first, replace(second, event_kind="E")])
    assert validation.missing_cells == 1 and not validation.complete


def test_unknown_title_tries_ocr_repair_before_accepting_partial_markers():
    from core.events.extraction.models import DocumentPage
    from core.events.extraction.page_router import route_page

    text = "12/02/2024 E 08:05 U 2l:21\nInd. notturna num. 2 o r e 10.15"
    route = route_page(DocumentPage(1, text, None).parser_input(), text, preferred="explicit_markers")
    assert route.attempts[0] == "explicit_markers"
    assert route.parser.parser_id == "ocr_markers"
    assert route.validated
    assert [(e.event_kind, e.event_time_hhmm) for e in route.rows[0].events] == [
        ("E", "08:05"), ("U", "21:21"),
    ]
