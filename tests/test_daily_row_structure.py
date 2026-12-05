"""Reduced, non-identifying regression fixtures from inspector references."""
import pytest
from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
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


def test_impossible_day_is_not_daily_row_or_continuation():
    d = page([anchor("28", "VE", "E08:00", "U14:00"),
              anchor("31", "LU", "E19:48", "U21:05")], "Febbraio 2025")
    assert not any(day == 31 for day, _, _ in punches(reconcile(d)[1]))
