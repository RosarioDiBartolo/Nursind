from pathlib import Path

import pytest

from core.events.extraction.models import DocumentLine
from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.page_evidence import analyze_page, validate_page
from core.events.extraction.parsers.explicit_punches import explicit_signals
from tests.test_structural_engines import document, reconcile, punches


@pytest.mark.parametrize("date_cell,expected", [
    ("lun 02/01/23", ["2023-01-02 08:15:00"]),
    ("mer 02/01/23", []),
    ("lun 02/01/22", []),
    ("lun 32/01/23", []),
])
def test_row_date_checked_against_weekday_and_printed_range(date_cell, expected):
    d = document([[(10, date_cell), (70, "E0815")]], title="DAL 01/01/2023 AL 31/01/2023")
    _, events, pages, *_ = parse_document_pages(document=d, source_context={"source_doc_json":"fixture"},
                                               source_path=Path("fixture.pdf"), max_unmatched_examples_per_file=1)
    assert [event["event_ts"] for event in events] == expected
    if expected:
        assert pages[0]["candidate_punches"] == 1
    else:
        assert pages[0]["review_required"]
    assert bool(pages[0]["review_required"]) == (not expected)


def test_print_timestamp_and_scattered_direction_do_not_route_to_movements():
    d = document([[(5,"17"), (18,"LU"), (70,"E0815")]], title="04/06/2024 07:10 AM")
    _, _, comparison = reconcile(d)
    assert not comparison["disagreement"]
    page = d["layout"]["pages"][0]
    ev = analyze_page(page,d["document"]["full_text"])
    assert [r["line_id"] for r in ev["rows"]] == ["p1_l1"]


def test_semantic_region_retains_unoriented_clock_and_excludes_accounting():
    d = document([[(5,"GG"),(48,"Timbrature"),(140,"Giustificativi"),(190,"Ore")],
                  [(5,"17"),(20,"LU"),(50,"08:05"),(104,"311"),(155,"06:00")]])
    evidence = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    validate_page(evidence, [], [], "skipped_non_event")
    assert [(p["text"],p["reason"]) for p in evidence["punches"]] == [("08:05","ambiguous_direction")]


def test_character_anchors_split_annotated_punches_on_text_only_page():
    raw = "17 LU e14:01[05] u16:16[05] 06:00"
    evidence = analyze_page({},raw)
    assert [raw[p["char_start"]:p["char_end"]] for p in evidence["punches"]] == ["e14:01[05]","u16:16[05]"]
    assert all(p["bbox"] is None for p in evidence["punches"])
    assert not evidence["uncertain"]


def test_competing_geometric_pair_retains_uncertainty():
    d = document([[(5,"17"),(20,"LU"),(100,"08:00"),(112,"E"),(124,"09:00")]])
    assert not punches(reconcile(d)[1])
    ev = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    assert ev["uncertain"]


def test_damaged_explicit_clock_preserves_source_word():
    d = document([[(5,"17"),(20,"LU"),(70,"E08:7?")]])
    ev = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    assert [(p["text"],p["reason"]) for p in ev["uncertain"]] == [("E08:7?","unrecognized_punch_lexeme")]


@pytest.mark.parametrize("raw,kind,time", [("U2342-003","U","23:42"),("E0735-0040","E","07:35"),
    ("|E1952","E","19:52"),("U0756","U","07:56"),("e20:00[]","E","20:00"),("e14:01[05]","E","14:01"),
    ("u16:16[05]","U","16:16"),("E 13:40","E","13:40"),("U 21:05","U","21:05")])
def test_explicit_clock_lexemes(raw,kind,time):
    line = DocumentLine(1,raw,0,len(raw))
    result, = explicit_signals(line,1,"")
    assert (result.event_kind,result.event_time_hhmm) == (kind,time)
    assert result.event_raw == raw[result.match_start:result.match_end]



def test_indemnity_summary_ends_the_punch_region():
    d = document([[(10,"17"),(30,"LU"),(70,"E0815")],
                  [(5,"Ind. festive:"),(100,"o"),(112,"r"),(124,"e"),(136,"16.00")]])
    evidence = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    assert [p["text"] for p in evidence["punches"]] == ["E0815"]
    assert not evidence["uncertain"]
    assert any(label["kind"] == "summary" for label in evidence["labels"])


def test_direction_after_terminal_code_has_its_own_character_span():
    d = document([[(10,"17"),(28,"LU"),(70,"-81U2000")]])
    evidence = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    candidate, = evidence["punches"]
    assert punches(reconcile(d)[1]) == [(17,"U","20:00")]
    assert candidate["context"][candidate["char_start"]:candidate["char_end"]] == "U2000"
