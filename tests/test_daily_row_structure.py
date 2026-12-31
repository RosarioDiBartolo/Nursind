"""Reduced, non-identifying regression fixtures from inspector references."""
from datetime import date
from pathlib import Path

import pytest
from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.parsing import calendar_dow
from tests.test_structural_engines import document, reconcile, punches


def page(rows, title, pitch=10.0, height=8.0):
    d = document(rows, title=title)
    layout = d["layout"]["pages"][0]
    for n, line in enumerate(layout["lines"]):
        for index in line["word_indices"]:
            word = layout["words"][index]
            word.update(y0=n*pitch, y1=n*pitch+height,
                        x1=word["x0"]+len(word["text"])*4.8)
    return d


def anchor(day, dow, entry, exit):
    return [(14, day), (28.4, dow), (46, entry), (131, exit),
            (369, "07:12"), (410, "07:12")]


@pytest.mark.parametrize("title,day,dow,next_day,next_dow,initial,continuations", [
    ("Maggio 2025", 5, "LU", "06", "MA", ("E06:52[04]", "U14:17[04]"),
     [("E19:53[04]-03", "U21:08[04]-03")]),
    ("Luglio 2025", 15, "MA", "16", "ME", ("E07:03[04]", "U14:12[04]"),
     [("E19:48[04]-03", "U21:05[04]-03"), ("E21:52[04]-03", "U23:20[04]-03")]),
])
def test_wrapped_colon_punches_retain_day_and_physical_provenance(
        title, day, dow, next_day, next_dow, initial, continuations):
    d = page([anchor(str(day).zfill(2), dow, *initial),
              *[[(46, a), (131, b)] for a, b in continuations],
              anchor(next_day, next_dow, "E08:00[04]", "U14:00[04]")], title)
    expected = [(day, raw[0], raw[1:6]) for pair in [initial, *continuations] for raw in pair]
    for parsed in (ExplicitPunchesEngine().parse_document(d), reconcile(d)[1]):
        assert [p for p in punches(parsed) if p[0] == day] == expected
        events = [e for row in parsed for e in row.events if e.day == day]
        assert [e.event_raw for e in events] == [
            raw for pair in [initial, *continuations] for raw in pair]
        assert [e.line.line_id for e in events] == [
            f"p1_l{i}" for i in range(1, len(continuations)+2) for _ in range(2)]
        assert [e.source_bbox_x0 for e in events] == [46, 131]*(len(continuations)+1)
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert not evidence["uncertain"]
    assert len(evidence["punches"]) == len(expected)+2


@pytest.mark.parametrize("middle,following", [
    ([[(46, "E19:48[04]-03"), (131, "U21:05[04]-03")]], "17"),
    ([[(14, "Saldo mese"), (46, "E19:48[04]-03")]], "16"),
    ([[(46, "E19:48[04]-03"), (300, "U21:05[04]-03")]], "16"),
    ([[(14, "GG"), (46, "Timbrature")], [(46, "E19:48[04]-03")]], "16"),
])
def test_continuation_does_not_cross_missing_day_summary_or_misaligned_column(middle, following):
    d = page([anchor("15", "MA", "E07:03[04]", "U14:12[04]"), *middle,
              anchor(following, "ME" if following == "16" else "GI", "E08:00[04]", "U14:00[04]")], "Luglio 2025")
    assert not any(t in {"19:48", "21:05"} for _, _, t in punches(reconcile(d)[1]))


def test_daily_rows_without_pairs_and_summary_boundary():
    d = page([
        anchor("23", "ME", "E07:14[137]", "U14:33[58]"),
        anchor("24", "GI", "E13:53[137]", "U20:50[137]"),
        [(14,"25"), (28.4,"VE*"), (46,"E20:59[137]"), (289,"03:00")],
        [(14,"26"), (28.4,"SA"), (46,"U07:19[37]"), (289,"07:15")],
        [(14,"27"), (28.4,"DO*")],
        [(14,"30"), (28.4,"ME"), (289,"-06:00")],
        [(289,"07:11"), (451,"16:49")],
        [(14,"Debito mensile"), (140,"144:00"), (270,"127:11")],
        [(14,"Saldo al mese prec."), (140,"-85:22"), (324,"00:00")],
        [(14,"Scost. negativi"), (140,"-51:02"), (324,"00:00")],
        [(14,"DFER041G"), (60,"FERIE ANNO PRECEDENTE"), (230,"10.0")],
        [(14,"DFER051G"), (60,"FERIE ANNO IN CORSO"), (230,"32.0")],
        [(14,"DFER061G"), (60,"FESTIVITA' SOPPRESSE"), (230,"4.0")],
    ], "Aprile 2025", pitch=11)
    expected = [(23,"E","07:14"), (23,"U","14:33"), (24,"E","13:53"),
                (24,"U","20:50"), (25,"E","20:59"), (26,"U","07:19")]
    assert punches(reconcile(d)[1]) == expected
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert {r["line_id"] for r in evidence["rows"]} == {f"p1_l{i}" for i in range(1,7)}
    assert not evidence["uncertain"]
    assert len(evidence["punches"]) == len(expected)
    assert {r["line_id"] for r in evidence["labels"] if r["kind"] == "summary"} >= {
        f"p1_l{i}" for i in range(8,14)}


@pytest.mark.parametrize("overshoot,bottom,accepted", [
    (5, 22, True), (2, 22, False), (0, 22, False), (5, 27, False),
])
def test_wrapped_run_ignores_only_distant_accounting_overhang(overshoot, bottom, accepted):
    d = page([anchor("15", "MA", "E07:03[04]", "U14:12[04]"),
              [(46, "e15:12[]"), (131, "u18:04[]-SF")],
              [(46, "E19:00[04]")],
              [(14, "16"), (28.4, "ME")]], "Luglio 2025")
    layout = d["layout"]["pages"][0]
    layout["words"][overshoot]["y1"] = bottom
    events = [e for row in reconcile(d)[1] for e in row.events
              if e.line.line_id in {"p1_l2", "p1_l3"}]
    expected = [(15, "p1_l2", 0), (15, "p1_l2", 1), (15, "p1_l3", 0)]
    assert [(e.day, e.line.line_id, e.source_word_start) for e in events] == (
        expected if accepted else [])


def _tilted_month(slope=.04):
    rows, days = [], []
    for day in range(1, 31):
        if day in (1, 2):
            rows.append([(210, "U16:00")])
            days.append(day)
        row = [(10, str(day)), (28, calendar_dow(date(2024, 6, day)))]
        if day <= 8:
            row.append((90, "E08:00"))
        if day in (3, 4, 5):
            row.append((210, "U16:00"))
        rows.append(row)
        days.append(day)
    fixture = document(rows)
    layout = fixture["layout"]["pages"][0]
    for line, day in zip(layout["lines"][1:], days):
        for j in line["word_indices"]:
            w = layout["words"][j]
            x = w["x0"]
            y = (day + int(x == 210 and day >= 3)) * 16 - slope * (x - 10)
            w.update(confidence=99, line_id=line["line_id"], y0=y, y1=y+10)
    return fixture


def _parsed(d):
    _, events, pages, *_ = parse_document_pages(
        document=d, source_context={"source_doc_json": "fixture.json"},
        source_path=Path("fixture.pdf"), max_unmatched_examples_per_file=0)
    return events, pages[0]


def test_tilted_ocr_preserves_clock_ids_and_links_to_distinct_printed_days():
    events, page_result = _parsed(_tilted_month())
    evidence = page_result["_evidence"]
    assert len({e["event_id"] for e in events}) == len(events) == 13
    assert len({e["source_event_ref"] for e in events}) == 13
    exits = [e for e in events if e["event_kind"] == "U"]
    assert [int(e["event_ts"][8:10]) for e in exits] == [1, 2, 4, 5, 6]
    assert exits[2]["source_line_id"] == "p1_l5"
    assert exits[2]["event_id"].endswith(":l6:i1")
    assert evidence["event_row_links"][exits[2]["event_id"]]["line_id"] == "p1_l6"
    assert evidence["tilted_rows"]["moved"] == 3


def test_tilted_ocr_leaves_clocks_over_an_unreadable_day_unassigned():
    d = _tilted_month()
    layout = d["layout"]["pages"][0]
    line = layout["lines"][8]
    layout["words"][line["word_indices"][0]]["text"] = "0,6"
    line["text"] = "0,6" + line["text"][1:]
    events, result = _parsed(d)
    assert "p1_l7" in result["_evidence"]["tilted_rows"]["unresolved"]
    assert not any(e["event_kind"] == "U" and e["source_line_id"] == "p1_l7" for e in events)
    assert result["review_required"]
    assert "missing_tilted_row_date" in result["quality_reasons"]


def test_no_tilt_repair_on_regular_native_or_inconsistent_grids():
    assert "tilted_rows" not in _parsed(_tilted_month(0))[1]["_evidence"]
    d = _tilted_month()
    words = d["layout"]["pages"][0]["words"]
    words[0]["y0"] += 6
    words[0]["y1"] += 6
    assert "tilted_rows" not in _parsed(d)[1]["_evidence"]
    d = _tilted_month()
    for word in d["layout"]["pages"][0]["words"]:
        del word["confidence"]
    assert "tilted_rows" not in _parsed(d)[1]["_evidence"]


def test_impossible_day_is_not_daily_row_or_continuation():
    d = page([anchor("28", "VE", "E08:00", "U14:00"),
              anchor("31", "LU", "E19:48", "U21:05")], "Febbraio 2025")
    assert not any(day == 31 for day, _, _ in punches(reconcile(d)[1]))
