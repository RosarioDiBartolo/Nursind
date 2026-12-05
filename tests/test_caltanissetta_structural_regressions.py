from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.date_evidence import locate_dates
from tests.test_structural_engines import document, reconcile, punches


def test_administrative_code_is_not_compact_clock():
    d = document([[(10, "17"), (28, "Lu"), (70, "E0800"), (110, "U1512"),
                   (400, "912"), (412, "USCITA"), (424, "PER"), (436, "SERVIZIO")],
                  [(400, "912"), (412, "USCITA"), (424, "PER"), (436, "SERVIZIO")]])
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert [(p["direction"], p["time"]) for p in evidence["punches"]] == [("E", "08:00"), ("U", "15:12")]
    assert punches(reconcile(d)[1]) == [(17, "E", "08:00"), (17, "U", "15:12")]


def test_bare_date_and_ocr_year_with_calendar_corroboration():
    d = document([[(10, "ven 01/01/21"), (70, "E0800")],
                  [(10, "sab 02/01/21"), (70, "U1200")],
                  [(10, "dom 03/01/24"), (70, "E0753"), (110, "U1827")],
                  [(10, "06/01/21"), (70, "E0753"), (110, "U1740")]], title="Gennaio 2021")
    rows = reconcile(d)[1]
    assert (3, "E", "07:53") in punches(rows)
    assert (6, "U", "17:40") in punches(rows)
    assert {r.printed_date.isoformat() for r in rows if r.printed_date} >= {"2021-01-03", "2021-01-06"}


def test_bracketed_continuation_with_separate_direction_words():
    d = document([[(10, "17"), (28, "Lu"), (70, "E0800"), (110, "U1200")],
                  [(70, "E"), (82, "14:45"), (110, "U"), (122, "15:58")],
                  [(10, "18"), (28, "Ma"), (70, "E0800")]])
    assert punches(reconcile(d)[1]) == [(17, "E", "08:00"), (17, "U", "12:00"),
                                       (17, "E", "14:45"), (17, "U", "15:58"),
                                       (18, "E", "08:00")]


def test_page_date_uses_source_words_and_not_whole_line():
    d = document([[(10, "Mese"), (30, "Gennaio"), (60, "2021"), (100, "Altro")]], title="")
    layout = d["layout"]["pages"][0]
    period, _ = locate_dates(layout, 2021, 1, "text", [])
    assert period["anchors"][0]["text"] == "Gennaio 2021"
    assert period["anchors"][0]["bbox"] == [30, 16, 70, 28]
    inferred, _ = locate_dates(layout, 2021, 1, "filename", [])
    assert inferred["anchors"] == []


def test_movement_period_uses_printed_dates_not_corrected_or_inferred_values():
    d = document([[(10, "03/01/24"), (70, "E0753")],
                  [(10, "06/01/21"), (70, "E0753")]], title="")
    layout = d["layout"]["pages"][0]
    rows = [{"line_id": "p1_l1", "day": 3, "date": "2021-01-03"},
            {"line_id": "p1_l2", "day": 6, "date": "2021-01-06"}]
    period, daily = locate_dates(layout, 2021, 1, "movement_dates", rows)
    assert [a["text"] for a in period["anchors"]] == ["06/01/21"]
    assert daily[0]["corrected"]
    assert daily[0]["raw_date"] == "2024-01-03"
