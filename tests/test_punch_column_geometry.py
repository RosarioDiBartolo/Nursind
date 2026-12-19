"""Synthetic regression for malformed OCR headers and silent clock loss."""

from copy import deepcopy
from pathlib import Path

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.parsers.column_punches import ColumnPunchesEngine
from core.integration.catalog import page_catalog
from core.semantic.convert import build_page
from core.semantic.page_state import functional_state
from tests.test_structural_engines import document, punches


def _parse(d):
    _, events, pages, *_ = parse_document_pages(
        document=d, source_context={"source_doc_json": "fixture.json"},
        source_path=Path("fixture.pdf"), max_unmatched_examples_per_file=2,
    )
    return events, pages[0]


def _evidence(d):
    return analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])


def _semantic_page(d, events, page):
    layout = d["layout"]["pages"][0]
    evidence = page["_evidence"]
    view = page_catalog(page, evidence, events, layout["lines"])
    return build_page(page, evidence, events, layout, {}, view), view


def _numbered_grid():
    d = document([
        [(10, "Data"), (30, "Turno"), (65, "Entwl"), (100, "User"),
         (130, "Ent-2"), (160, "Use-2"), (205, "Ricon."), (325, "Ore")],
        [(10, "17"), (25, "Lu"), (55, "201"), (76, "13,40"), (100, "21,05"), (205, "07,25"), (235, "06,00")],
        [(10, "18"), (25, "Ma"), (55, "202"), (76, "20,40"), (205, "06,00")],
        [(10, "19"), (25, "Me"), (55, "202"), (102, "7,14"), (205, "10,30")],
        [(10, "20"), (25, "Gi"), (76, "08,10"), (100, "12,15"), (130, "13,22"), (160, "17,15")],
    ])
    for word in d["layout"]["pages"][0]["words"]:
        if word["text"] in {"Entwl", "User", "Ent-2", "Use-2"}:
            word["x1"] = 158 if word["text"] == "Entwl" else word["x0"] + 20
    return d


def test_oversized_header_is_reconstructed_without_mutating_source_or_counting_codes():
    d = _numbered_grid()
    before = deepcopy(d)
    expected = [(17, "E", "13:40"), (17, "U", "21:05"), (18, "E", "20:40"),
                (19, "U", "07:14"), (20, "E", "08:10"), (20, "U", "12:15"),
                (20, "E", "13:22"), (20, "U", "17:15")]
    assert punches(ColumnPunchesEngine().parse_document(d)) == expected
    evidence = _evidence(d)
    assert len(evidence["punches"]) == len(expected)
    assert not evidence["uncertain"]
    first = evidence["columns"][0]
    assert first["geometry"] == "reconstructed" and first["inferred_center"]
    assert first["center"] == 80 and first["bbox"][0] == 65 and first["bbox"][2] == 158
    events, page = _parse(d)
    assert len(events) == page["candidate_punches"] == 8
    assert page["quality_state"] == "COMPLETE" and not page["review_required"]
    assert functional_state(_semantic_page(d, events, page)[0]) == "READY"
    assert d == before


def test_ambiguous_header_with_insufficient_anchors_does_not_invent_directions():
    d = document([
        [(10, "Data"), (70, "Ent1"), (100, "Usc1"), (170, "Ore")],
        [(10, "17"), (25, "Lu"), (75, "08:10"), (100, "14:20"), (170, "06:10")],
    ])
    # Both punch headings have the same center, with no third/fourth anchor.
    d["layout"]["pages"][0]["words"][1]["x1"] = 140
    evidence = _evidence(d)
    assert not punches(ColumnPunchesEngine().parse_document(d))
    assert {p["time"] for p in evidence["punches"]} == {"08:10", "14:20"}
    assert all(p["direction"] is None for p in evidence["punches"])
    assert any(p["reason"] == "ambiguous_punch_column_geometry" for p in evidence["geometry_issues"])
    events, page = _parse(d)
    assert not events and page["review_required"]
    semantic, view = _semantic_page(d, events, page)
    assert functional_state(semantic) == "REVIEW_REQUIRED"
    assert not any(t.get("line") == "p1_l1" for t in view["targets"].values())


def test_clock_between_valid_slots_is_reviewable_not_silently_discarded():
    d = document([
        [(10, "Giorno"), (70, "Ent1"), (110, "Usc1"), (150, "Totale")],
        [(10, "17"), (25, "Lu"), (70, "08:00"), (110, "14:00"), (150, "06:00")],
        [(10, "18"), (25, "Ma"), (90, "09:15"), (150, "06:00")],
    ])
    evidence = _evidence(d)
    assert [(p["time"], p["direction"]) for p in evidence["punches"]] == [
        ("08:00", "E"), ("14:00", "U"), ("09:15", None),
    ]
    events, page = _parse(d)
    assert len(events) == 2 and page["candidate_punches"] == 3
    assert page["unmatched_punches"] == 1 and page["review_required"]
    semantic, view = _semantic_page(d, events, page)
    assert functional_state(semantic) == "REVIEW_REQUIRED"
    assert any(g.get("type") == "unresolved_event" for g in semantic["gaps"])


def test_missing_header_label_between_two_entries_does_not_invent_an_exit():
    d = document([
        [(10, "Data"), (70, "Ent1"), (130, "Ent2"), (160, "Usc2"), (240, "Ore")],
        [(10, "17"), (25, "Lu"), (100, "14:22"), (240, "06:00")],
        [(10, "18"), (25, "Ma"), (70, "08:04"), (240, "06:00")],
    ])
    events, page = _parse(d)
    assert len(events) == 1 and events[0]["event_kind"] == "E"
    assert page["candidate_punches"] == 2 and page["unmatched_punches"] == 1
    semantic, view = _semantic_page(d, events, page)
    assert functional_state(semantic) == "REVIEW_REQUIRED"
