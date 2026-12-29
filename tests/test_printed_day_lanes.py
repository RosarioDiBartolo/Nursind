"""Ordinary parsing of original cells, including the negative controls of S1/S2."""
import pytest

from core.events.extraction.parsers.column_geometry import body_lines, inspect_header
from core.events.extraction.parsers.common import iter_preferred_lines
from core.semantic.parser_compatibility import SELECTORS
from test_contextual_weekday_grid import calendar, parse, append_cell
from test_structural_engines import document


def numeric(*, first="E0033", duplicate="2", footer=True):
    rows = [[(30, "Timbrature"), (300, "Causali")],
            [(5, "02"), (32, "E2025"), (65, "U0718")],
            [(5, "05")], [(5, "07")], [(5, "12"), (32, first), (65, "U0715")],
            [(5, duplicate)], [(5, "27"), (32, "E0028"), (65, "U0715")]]
    if footer:
        rows.extend([[(30, "Totali")], [(5, "29"), (32, "E0034"), (65, "U0716")]])
    return document(rows, title="MESE APRILE 2017")


@pytest.mark.parametrize("duplicate", ["2", "*02", "02"])
def test_numeric_lane_repeated_day_and_footer(duplicate):
    doc = numeric(duplicate=duplicate)
    assert SELECTORS["printed_punch_lanes.v1"](doc["layout"]["pages"][0])
    events, _ = parse(doc)
    assert [(e["event_ts"][:10], e["event_raw"]) for e in events] == [
        ("2017-04-12", "E0033"), ("2017-04-12", "U0715"),
        ("2017-04-27", "E0028"), ("2017-04-27", "U0715")]
    assert all(e["source_line_id"] in {"p1_l5", "p1_l7"} for e in events)


def test_real_header_preserved_inside_body():
    lines = list(iter_preferred_lines(document([
        [(30, "Timbrature"), (300, "Causali")], [(32, "E1"), (65, "U1")],
        [(5, "12"), (32, "E0033"), (65, "U0715")], [(30, "Totali")]])))
    body = body_lines(lines)
    assert inspect_header(lines[-3], body=body)
    assert not inspect_header(lines[-2], body=body)


@pytest.mark.parametrize("first", ["E0033#", "E2400", "E1260", "E9033", "E00330"])
def test_no_partial_or_repaired_pair(first):
    assert [e["event_raw"] for e in parse(numeric(first=first))[0]] == ["E0028", "U0715"]
    assert not parse(numeric(footer=False))[0]


def test_bordered_dates_need_period_repeated_support_and_weekday_agreement():
    rows = [[(1, "|"), (60, "Data"), (140, "Ent")],
            [(1, "|"), (60, "26"), (80, "domenica")],
            [(1, "i"), (60, "27"), (80, "lunedi"), (140, "E12:41"), (185, "U21:09")],
            [(1, "|"), (60, "28"), (80, "martedi")]]
    assert [e["event_raw"] for e in parse(document(rows, "Agosto 2018"))[0]] == ["E12:41", "U21:09"]
    for title in ("", "Agosto 2019"):
        assert not parse(document(rows, title))[0]
    assert not parse(document(rows[:-1], "Agosto 2018"))[0]


@pytest.mark.parametrize("raw,clock", [("0651", "06:51"), ("1335", "13:35"), ("0000", "00:00")])
def test_exact_compact_only_inside_one_observed_cell(raw, clock):
    doc = calendar("Glorno", monday=True)
    append_cell(doc, 5, raw, 100)
    events, page = parse(doc)
    extra, = [e for e in events if e["event_raw"] == raw]
    assert extra["event_ts"][11:16] == clock and extra["source_slot"] == "ent_1"
    assert any(p.get("normalization_kind") == "weekday_grid_compact_hhmm"
               for p in page["_evidence"]["punches"])


@pytest.mark.parametrize("raw,x", [("2559", 100), ("0651", 88), ("1335", 220), ("0651#", 100)])
def test_invalid_or_unbound_compact(raw, x):
    doc = calendar("Glorno", monday=True)
    append_cell(doc, 5, raw, x)
    assert len(parse(doc)[0]) == 4


def test_compact_cannot_replace_existing_clock_or_detached_marker():
    doc = calendar("Glorno", monday=True)
    append_cell(doc, 2, "0651", 111)
    append_cell(doc, 5, "1335", 100)
    append_cell(doc, 5, "o", 109)
    assert [e["event_raw"] for e in parse(doc)[0]] == ["06:34l", "14;01", "06 35", "14:02t"]


def test_low_confidence_digits_stay_unresolved():
    doc = calendar("Glorno", monday=True)
    append_cell(doc, 9, "2020", 130)
    doc["layout"]["pages"][0]["words"][-1]["confidence"] = 87.686
    events, page = parse(doc)
    assert len(events) == 4
    assert any(g.get("text") == "2020" for g in page["_evidence"]["uncertain"])


def test_select_before_calendar_or_pair_rejection(tmp_path):
    from core.events.extraction.versioning import document_fingerprint
    from core.pipeline.fingerprints import fingerprint
    from core.semantic.parser_compatibility import plan_document
    from test_parser_compatibility import fixture

    args = fixture(tmp_path)
    layout = numeric(footer=False)["layout"]["pages"][0]
    args["payload"]["layout"]["pages"][0] = layout
    args["doc"]["pages"][0]["diagnostics"]["layout_revision"] = fingerprint(layout)
    args["manifest"]["document_hashes"]["doc.json"] = fingerprint(args["doc"])
    args["prior"]["document_fingerprints"]["doc.json"] = document_fingerprint(
        args["row"], args["payload"], args["input_dir"])
    args["patch"]["selector"] = "printed_punch_lanes.v1"
    assert plan_document(**args)["parse"] == ["doc.json#p1"]
