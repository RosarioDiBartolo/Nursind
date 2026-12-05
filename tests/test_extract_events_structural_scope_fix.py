"""Targeted regressions for shared structural scope and labelled movements."""
from core.events.extraction.page_evidence import analyze_page
from tests.test_structural_engines import document, reconcile, punches


def test_summary_continuation_never_generates_punches_and_daily_rows_survive():
    d = document([
        [(10, "17"), (28, "LU"), (70, "E0815")],
        [(5, "Riepilogo")],
        [(100, "o"), (112, "r"), (124, "e"), (136, "21.30")],
        [(10, "18"), (28, "MA"), (70, "U1512")],
    ])
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert [(p["direction"], p["time"]) for p in evidence["punches"]] == [("E", "08:15"), ("U", "15:12")]
    assert not evidence["uncertain"]
    assert punches(reconcile(d)[1]) == [(17, "E", "08:15"), (18, "U", "15:12")]


def test_labelled_movements_are_not_cross_associated():
    d = document([
        [(10, "30/08/2017")], [(70, "Ora:"), (100, "12:15")],
        [(70, "Verso:"), (100, "Uscita")],
        [(10, "31/08/2017")], [(70, "Ora:"), (100, "13:43")],
        [(70, "Verso:"), (100, "Entrata")],
        [(10, "01/09/2017")], [(70, "Ora:"), (100, "10:15")],
        [(10, "02/09/2017")], [(70, "Ora:"), (100, "11:30")],
        [(70, "Verso:"), (100, "Uscita")],
    ], title="Timbrature")
    rows = reconcile(d)[1]
    assert punches(rows) == [(30, "U", "12:15"), (31, "E", "13:43"), (2, "U", "11:30")]
    assert any(r.unresolved_reason for r in rows)
    assert any(r.printed_date and str(r.printed_date) == "2017-08-31" for r in rows)


def test_damaged_day_requires_calendar_and_neighbouring_anchors():
    d = document([
        [(10, "4"), (28, "DO"), (70, "E0800")],
        [(10, "luOS"), (70, "U2342-003"), (400, "06.00")],
        [(10, "6"), (28, "MA"), (70, "E0800")],
    ], title="Giugno 2023")
    # 5 June 2023 was Monday; the OCR token can be recovered uniquely.
    assert (5, "U", "23:42") in punches(reconcile(d)[1])
    d["document"]["full_text"] = d["document"]["full_text"].replace("Giugno 2023", "Giugno 2024")
    d["layout"]["pages"][0]["lines"][0]["text"] = "Giugno 2024"
    assert (5, "U", "23:42") not in punches(reconcile(d)[1])



def test_ore_label_and_accounting_column_are_not_punches():
    d = document([
        [(10, "Giorno"), (70, "Ent1"), (110, "Usc1"), (190, "Totale")],
        [(10, "17"), (28, "LU"), (70, "E0815"), (110, "15:12"), (190, "E06:00")],
        [(10, "18"), (28, "MA"), (70, "E0900"), (160, "o"), (171, "r"), (182, "e"), (193, "06.00")],
    ])
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert [(p["direction"], p["time"]) for p in evidence["punches"]] == [("E", "08:15"), ("U", "15:12"), ("E", "09:00")]
    assert punches(reconcile(d)[1]) == [(17, "E", "08:15"), (17, "U", "15:12"), (18, "E", "09:00")]


def test_laspezia_footer_debit_starts_summary_region():
    d = document([
        [(10, "gi"), (30, "01"), (70, "E0032"), (110, "U0721")],
        [(10, "Debito mensile"), (100, "156.00"), (180, "Saldo mese")],
        [(10, "Festivita intere"), (70, "1"), (150, "Ind. notturna num."),
         (250, "2"), (270, "o"), (282, "r"), (294, "e"), (306, "21.30")],
    ], title="RILEVAZIONE DEL MESE DI SETTEMBRE 2016")
    evidence = analyze_page(d["layout"]["pages"][0], d["document"]["full_text"])
    assert [(p["direction"], p["time"]) for p in evidence["punches"]] == [("E", "00:32"), ("U", "07:21")]
    assert not evidence["uncertain"]
    assert punches(reconcile(d)[1]) == [(1, "E", "00:32"), (1, "U", "07:21")]


def test_benevento_page_69_real_geometry_and_blank_date_cell():
    # Reduced, non-identifying fixture from the real Extract Documents artifact.
    raw = [('p69_l1', [{'text': '31/08/2017', 'x0': 159.321, 'y0': 26.88, 'x1': 208.262, 'y1': 35.04}]), ('p69_l2', [{'text': 'ora:', 'x0': 216.633, 'y0': 31.68, 'x1': 232.226, 'y1': 36.72}, {'text': '13:43', 'x0': 237.332, 'y0': 30.24, 'x1': 260.842, 'y1': 36.72, 'blank_date_cell': False}]), ('p69_l3', [{'text': 'verso:', 'x0': 216.393, 'y0': 41.52, 'x1': 241.343, 'y1': 46.56}, {'text': 'Entrata', 'x0': 246.236, 'y0': 40.08, 'x1': 274.784, 'y1': 46.56}]), ('p69_l6', [{'text': 'ora:', 'x0': 216.633, 'y0': 56.4, 'x1': 232.226, 'y1': 61.68}, {'text': '20:02', 'x0': 236.907, 'y0': 54.96, 'x1': 260.897, 'y1': 61.44, 'blank_date_cell': True}]), ('p69_l7', [{'text': 'verso:', 'x0': 216.393, 'y0': 66.24, 'x1': 241.343, 'y1': 71.28}, {'text': 'Uscita', 'x0': 246.291, 'y0': 64.8, 'x1': 270.521, 'y1': 71.28}]), ('p69_l8', [{'text': '01/09/2017', 'x0': 158.942, 'y0': 83.52, 'x1': 208.362, 'y1': 91.2}]), ('p69_l9', [{'text': 'ora:', 'x0': 216.633, 'y0': 88.08, 'x1': 231.986, 'y1': 93.12}, {'text': '07:38', 'x0': 236.978, 'y0': 86.64, 'x1': 260.968, 'y1': 93.12, 'blank_date_cell': False}]), ('p69_l10', [{'text': 'Verso)', 'x0': 216.393, 'y0': 97.92, 'x1': 241.343, 'y1': 102.96}, {'text': 'Entrata', 'x0': 246.362, 'y0': 96.48, 'x1': 274.91, 'y1': 102.96}]), ('p69_l13', [{'text': 'ora:', 'x0': 216.633, 'y0': 113.04, 'x1': 232.226, 'y1': 117.84}, {'text': '14:05', 'x0': 237.513, 'y0': 111.36, 'x1': 261.023, 'y1': 117.84, 'blank_date_cell': True}]), ('p69_l14', [{'text': 'verso:', 'x0': 216.633, 'y0': 122.64, 'x1': 241.583, 'y1': 127.68}, {'text': 'Uscita', 'x0': 246.418, 'y0': 121.2, 'x1': 270.408, 'y1': 127.68}])]
    words, lines = [], []
    for lid, items in raw:
        indices = []
        for word in items:
            indices.append(len(words))
            words.append({**word, "word_index": len(words)})
        lines.append({"line_id": lid, "word_indices": indices, "text": " ".join(w["text"] for w in items)})
    layout = {"page_no": 69, "width": 595, "height": 842, "words": words, "lines": lines}
    text = "\n".join(line["text"] for line in lines)
    d = {"document": {"full_text": text, "page_count": 69}, "layout": {"pages": [layout]}}
    from core.events.extraction.parsers.movement_list import MovementListEngine
    rows = MovementListEngine().parse_document(d)
    expected = [("2017-08-31", "E", "13:43"), ("2017-08-31", "U", "20:02"),
                ("2017-09-01", "E", "07:38"), ("2017-09-01", "U", "14:05")]
    assert [(str(row.printed_date), e.event_kind, e.event_time_hhmm) for row in rows for e in row.events] == expected
    evidence = analyze_page(layout, text)
    assert [(p["direction"], p["time"]) for p in evidence["punches"]] == [(k, t) for _, k, t in expected]
    # Removing a printed direction must not steal the direction of the next clock.
    lines[:] = [line for line in lines if line["line_id"] != "p69_l3"]
    d["document"]["full_text"] = "\n".join(line["text"] for line in lines)
    rows = MovementListEngine().parse_document(d)
    assert [(str(row.printed_date), e.event_kind, e.event_time_hhmm) for row in rows for e in row.events] == expected[1:]
    assert any(row.unresolved_reason for row in rows)
