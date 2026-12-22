"""Regression tests for positive non-attendance and geometric empty proofs."""

from types import SimpleNamespace
from pathlib import Path

import pytest

from core.events.extraction.page_evidence import analyze_page, validate_page
from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.parsers.structural_rows import daily_header, probable_daily_prefix
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.parsing import calendar_dow
from datetime import date


NATIVE = {"method": "normal", "has_text_layer": True}


def layout_for(lines):
    words, rows = [], []
    for i, tokens in enumerate(lines):
        indices = []
        for token, left, right in tokens:
            indices.append(len(words))
            words.append(dict(word_index=len(words), text=token, x0=left, x1=right,
                              y0=i * 16, y1=i * 16 + 10))
        rows.append(dict(line_id=f"p1_l{i}", word_indices=indices,
                         text=" ".join(t[0] for t in tokens)))
    layout = {"page_no": 1, "width": 600, "height": 842, "words": words, "lines": rows}
    return layout, "\n".join(row["text"] for row in rows)


def monthly(*, token=None, skip_day=None, detached=False, detached_y=48, metadata=NATIVE):
    lines = [[("Giorno", 0, 35), ("Timbrature", 60, 120),
              ("Giustificativi", 230, 300), ("Ore", 380, 400)]]
    for day in range(1, 29):
        if day == skip_day:
            continue
        row = [(f"{calendar_dow(date(2026, 2, day))} | {day:02d}", 0, 40),
               ("GG:9Z999", 245, 285), ("06:00", 390, 425)]
        if token and day == 3 and not detached:
            row.insert(1, (token, 120, 155))
        lines.append(row)
    layout, text = layout_for(lines)
    if detached:
        # A visible value absent from the line reconstruction is still part
        # of the layout and must veto a claim of physical emptiness.
        layout["words"].append(dict(word_index=len(layout["words"]), text=token,
                                    x0=100, x1=130, y0=detached_y, y1=detached_y + 10))
    return analyze_page(layout, text, extraction_meta=metadata)


def quality(evidence, *, parser_rows=None, decision="parsed"):
    rows = [SimpleNamespace(line=SimpleNamespace(line_id=r["line_id"], line_no=r["line_no"]),
                            events=(), unresolved_reason=None) for r in evidence["rows"]]
    return validate_page(evidence, rows if parser_rows is None else parser_rows, [], decision)


@pytest.mark.parametrize("title,family", [
    ("Matricola descrizione competenze imponibile", "payroll_statement"),
    ("Azienda mese stampa motivi malattia permessi ore", "absence_balance_summary"),
    ("Riepilogo contatori teorico assenze", "attendance_balance_summary"),
])
def test_positive_accounting_signature_ignores_print_clock(title, family):
    text = title + "\nStampa 16:30\nSaldo ore 07:12"
    evidence = analyze_page({}, text, extraction_meta=NATIVE)
    assert evidence["classification_evidence"]["non_attendance_family"] == family
    assert quality(evidence, decision="skipped_non_event")["quality_state"] == "NON_ATTENDANCE"
    # OCR and a real movement are not admissible for the new exclusion.
    assert analyze_page({}, text, extraction_meta={"method": "ocr", "has_text_layer": True})[
        "classification_evidence"]["non_attendance_family"] is None
    punched = analyze_page({}, text + "\n01 LU E08:00 U14:00", extraction_meta=NATIVE)
    assert punched["relevance"] != "non_attendance"


def test_weekly_accounting_abbreviations_and_header_stamp_are_not_daily_cells():
    text = ("20/11/2026 12:30\nStampa ore periodo novembre\n"
            "Riepilogo contatori teorico assenze\nGIO 06:00 07:12\nGIO")
    assert not probable_daily_prefix("GIO")
    assert probable_daily_prefix("GIO O1 |")
    evidence = analyze_page({}, text, extraction_meta=NATIVE)
    assert evidence["classification_evidence"]["non_attendance_family"] == "attendance_balance_summary"
    assert quality(evidence, decision="skipped_non_event")["quality_state"] == "NON_ATTENDANCE"
    assert not analyze_page({}, text + "\nGIO O1 |", extraction_meta=NATIVE)[
        "classification_evidence"]["non_attendance_family"]


def test_empty_native_region_does_not_require_known_justification_codes():
    evidence = monthly()
    assert evidence["absence_rows"] == 0
    assert len(evidence["rows"]) == 28
    assert evidence["classification_evidence"]["empty_punch_region"]["days"] == list(range(1, 29))
    assert evidence["signals"]["accounting_clock_signals"] == 28
    assert not evidence["punches"]
    assert quality(evidence)["quality_state"] == "EMPTY_VALID"


@pytest.mark.parametrize("options", [
    {"token": "07:30"}, {"token": "??"}, {"token": "E08:00"},
    {"token": "07:30", "detached": True},
    {"token": "07:30", "detached": True, "detached_y": 470},
    {"skip_day": 12}, {"metadata": {"method": "ocr", "has_text_layer": True}},
])
def test_empty_geometry_is_not_claimed_when_not_proven(options):
    evidence = monthly(**options)
    assert not evidence["classification_evidence"]["empty_punch_region"]
    assert quality(evidence)["quality_state"] != "EMPTY_VALID"


def test_parser_failure_or_unmatched_rows_veto_new_empty_evidence():
    evidence = monthly()
    assert quality(evidence, decision="error_missing_year_month")["quality_state"] == "UNRECOGNIZED"
    assert quality(evidence, parser_rows=[])["quality_state"] == "UNRECOGNIZED"


@pytest.mark.parametrize("text,expected", [
    ("LU | 02 E08:00", (2, "LU")), ("| 02 | LU | E08:00", (2, "LU")),
    ("LU | 07:30", None), ("LU | 99", None),
])
def test_delimited_day_cell_header(text, expected):
    assert daily_header(text) == expected


def test_new_delimited_day_rows_keep_physical_event_anchors():
    layout, text = layout_for([
        [("LU | 02", 0, 40), ("E08:00", 100, 145), ("U14:00", 160, 205)],
        [("03 | MA |", 0, 40), ("E09:00", 100, 145), ("U15:00", 160, 205)],
    ])
    document = {"layout": {"pages": [layout]}, "document": {"full_text": text}}
    rows = ExplicitPunchesEngine().parse_document(document)
    assert [(r.day, r.dow, len(r.events)) for r in rows] == [(2, "LU", 2), (3, "MA", 2)]
    assert [(e.source_word_start, e.source_word_end) for r in rows for e in r.events] == [(1, 1), (2, 2)] * 2


def test_positive_family_is_published_as_page_decision_reason():
    layout, text = layout_for([
        [("Matricola", 0, 40), ("Descrizione", 60, 110), ("Competenze", 150, 200), ("Imponibile", 250, 300)],
        [("Stampa", 0, 40), ("16:30", 60, 90)],
    ])
    document = {"layout": {"pages": [layout]}, "document": {"full_text": text, "page_count": 1},
                "extraction": {"pages": [{**NATIVE, "page_no": 1}]}}
    _, events, pages, *_ = parse_document_pages(
        document=document, source_context={"source_doc_json": "fixture.json"},
        source_path=Path("fixture.pdf"), max_unmatched_examples_per_file=0)
    assert not events
    assert pages[0]["quality_state"] == "NON_ATTENDANCE"
    assert pages[0]["decision_reason"] == "payroll_statement"
    assert not pages[0]["review_required"]


@pytest.mark.parametrize("lines,meta,extra,expected", [
    (("Per autorizzazione a liquidare / compensare", "AVVERTENZE: VEDI RETRO"),
     NATIVE, None, "settlement_authorization"),
    (("Per autorizzazione a liquidare / compensare", "AVVERTENZE: VEDI RETRO"),
     {"method": "ocr"}, None, None),
    (("Per autorizzazione a liquidare / compensare",),
     NATIVE, None, None),
    (("Per autorizzazione a liquidare / compensare", "AVVERTENZE: VEDI RETRO"),
     NATIVE, "lower_content", None),
    (("Per autorizzazione a liquidare / compensare", "AVVERTENZE: VEDI RETRO",
      "Timbrature", "07 LU E08:00 U14:00"),
     NATIVE, None, None),
    (("Cedolino", "Matricola Competenze Imponibile", "Lordo Netto"),
     {"method": "ocr"}, None, "payroll_statement"),
    (("Cedolino", "Matricola Competenze"), {"method": "ocr"}, None, None),
    (("Cedolino", "Matricola Competenze Imponibile", "Lordo Netto",
      "07 LU E08:00 U14:00"),
     {"method": "ocr"}, None, None),
    (("Cedolino", "Matricola Competenze Imponibile", "Lordo Netto"),
     {"method": "ocr", "error": "incomplete"}, None, None),
])
def test_positioned_admin_form_requires_positive_evidence(lines, meta, extra, expected):
    layout, text = layout_for([[(line, 20, 320)] for line in lines])
    if extra == "lower_content":
        layout["words"].append(dict(word_index=len(layout["words"]), text="???",
                                    x0=20, x1=50, y0=500, y1=510))
    evidence = analyze_page(layout, text, extraction_meta=meta)
    assert evidence["classification_evidence"]["non_attendance_family"] == expected
    assert (quality(evidence, decision="skipped_non_event")["quality_state"]
            == "NON_ATTENDANCE") == bool(expected)


def test_footer_does_not_remove_supported_events():
    layout, text = layout_for([
        [("2026 luglio", 20, 100)],
        [("LU | 06", 20, 70), ("E08:00", 100, 145), ("U14:00", 160, 205)],
        [("Per autorizzazione a liquidare / compensare", 20, 320)],
        [("AVVERTENZE: VEDI RETRO", 20, 250)],
    ])
    _, events, pages, *_ = parse_document_pages(
        document={"layout": {"pages": [layout]},
                  "document": {"full_text": text, "page_count": 1},
                  "extraction": {"pages": [{**NATIVE, "page_no": 1}]}},
        source_context={"source_doc_json": "fixture.json"},
        source_path=Path("fixture.pdf"), max_unmatched_examples_per_file=0)
    assert [(event["event_kind"], event["event_time_hhmm"]) for event in events] == [
        ("E", "08:00"), ("U", "14:00"),
    ]
    assert pages[0]["quality_state"] != "NON_ATTENDANCE"


@pytest.mark.parametrize("code,label", [("5M90", "MALATTIA 90%"), ("VM10", "VISITA MEDICA"), ("3", "INFORTUNIO INAIL")])
def test_single_native_balance_continuation_needs_arithmetic_and_geometry(code, label):
    header = [[("Stampa del", 0, 60)], [("RILEVAZIONE DEL MESE DI APRILE", 0, 200)]]
    row = [(code, 12, 36), ("(", 46, 52), (label, 55, 170),
           ("90", 193, 205), ("1", 320, 330), ("89", 435, 450)]
    layout, text = layout_for(header + [row])
    e = analyze_page(layout, text, extraction_meta=NATIVE)
    assert e["classification_evidence"]["non_attendance_family"] == "monthly_accounting_continuation"
    assert quality(e, decision="skipped_non_event")["quality_state"] == "NON_ATTENDANCE"
    for variant, meta in [(row[:-1]+[("88", 435, 450)], NATIVE),
                          (row[:-1]+[("89", 341, 352)], NATIVE),
                          (row, {"method": "ocr"})]:
        layout, text = layout_for(header + [variant])
        assert analyze_page(layout, text, extraction_meta=meta)["classification_evidence"]["non_attendance_family"] is None
    layout, text = layout_for(header + [row, [("01 LU E08:00 U14:00", 5, 120)]])
    assert analyze_page(layout, text, extraction_meta=NATIVE)["relevance"] != "non_attendance"


@pytest.mark.parametrize("text,family", [
    ("Codice fiscale Matricola Competenze Imponibile Netto Importo Contributo", "payroll_statement"),
    ("Informativa trattamento dati personali consenso garante", "privacy_information_form"),
    ("Mandato trattamento dati personali delega firma avvocati", "legal_delegation_form"),
])
def test_full_page_form_positive_signature_without_daily_evidence(text, family):
    layout, full_text = layout_for([[(text, 20, 380)]])
    for w in layout["words"]:
        w["y0"], w["y1"] = 700, 710
    e = analyze_page(layout, full_text, extraction_meta={"method": "ocr"})
    assert e["classification_evidence"]["non_attendance_family"] == family
    layout, full_text = layout_for([[(text, 20, 380)], [("01 LU E08:00 U14:00", 5, 120)]])
    assert analyze_page(layout, full_text, extraction_meta={"method": "ocr"})["relevance"] != "non_attendance"
