from pathlib import Path

import pandas as pd

from core.events.extraction.monthly_header import monthly_title_year_month
from core.events.extraction.attendance_period import recover_attendance_period, reconsider_attendance_period
from types import SimpleNamespace
from core.events.extraction.page_analysis import parse_document_pages, resolve_page_year_month
from core.events.extraction.service import process_many_text_rows
from core.parsing import extract_events
from core.shifts.pairing.service import process_many_employee_events


def test_numeric_month_title_keeps_printed_anchors_and_precedes_filename():
    from tests.test_structural_engines import document

    doc = document([[(10, "Mese"), (45, "03/2021")],
                    [(10, "01"), (30, "LU"), (60, "E08:00"), (120, "U14:00")]],
                   title="Cartellino")
    _, events, pages, _, _ = parse_document_pages(
        document=doc, source_context={"source_doc_json": "synthetic.json"},
        source_path=Path("2017-09.pdf"), max_unmatched_examples_per_file=0,
    )
    assert [e["event_ts"][:10] for e in events] == ["2021-03-01"] * 2
    title = pages[0]["_evidence"]["page_date"]
    assert title["source"] == "header"
    assert [a["word_indices"] for a in title["anchors"]] == [[0, 1]]
    for text in ("MESE DI: 3 / 2021", "Mese 03/2021\nData stampa 01/01/2022"):
        assert resolve_page_year_month(page_text=text, source_path=Path("2017-09.pdf")) == (
            2021, 3, "header")
    for suffix in ("", " Altre colonne"):
        assert resolve_page_year_month(
            page_text="Marzo 2021\nMese 03/2021" + suffix, source_path=Path("2017-09.pdf")
        ) == (2021, 3, "text")


def test_conflicting_numeric_month_never_uses_filename_or_weaker_calendar():
    for text in ("Mese 13/2021", "Mese 12/03/2021", "Mese 03/2021\nMese 05/2021",
                 "Mese 03/2021 Altre colonne", "Aprile 2021\nMese 03/2021 Altre colonne",
                 "Mese 03/2021\nMese di Aprile 2021", "01 LU E08:00\nMese 03/2021"):
        assert resolve_page_year_month(page_text=text, source_path=Path("2017-09.pdf")) == (
            None, None, "numeric_header_conflict")
    text = "Mese 03/2021\nAprile 2021\n01 GI E08:00\n02 VE E08:00\n03 SA E08:00"
    _, events, pages, _, _ = parse_document_pages(
        document={"document": {"full_text": text}},
        source_context={"source_doc_json": "synthetic.json"},
        source_path=Path("2017-09.pdf"), max_unmatched_examples_per_file=0,
    )
    assert pages[0]["year_month_source"] == "numeric_header_conflict"
    assert not events


def test_title_recovers_only_supported_tokens_and_never_footer():
    assert monthly_title_year_month("SITUAZIONE MENSILE PRESENZE\nzozi\naprile\nMese chiuso") == (2021, 4)
    assert monthly_title_year_month("2017\nn\ufffdvembre;\nMese chiuso") == (2017, 11)
    assert monthly_title_year_month("2099 maggio\nMese chiuso\n27/05/2022") == (None, None)
    assert monthly_title_year_month("Mese chiuso\nTotale maggio 2022") == (None, None)


def test_undated_month_requires_title_and_matching_calendar():
    rows = [SimpleNamespace(day=n, dow=d) for n, d in enumerate(("GI", "VE", "SA"), 1)]
    texts = {1: "novembre 2022", 2: "dicembre\nGio 01", 3: "gennaio 2023"}
    assert recover_attendance_period(texts, 2, rows) == (2022, 12, "neighbor_titles_calendar")
    texts[2] = "DICEMBRE202 2\nGio 01"
    assert recover_attendance_period(texts, 2, rows) == (2022, 12, "ocr_title_calendar")
    texts[2] = "Gio 01\nCodice tipo stampa: dicembre 2022"
    assert recover_attendance_period(texts, 2, rows) is None
    texts[2] = "dicembre"
    texts[1] = "novembre 2021"
    assert recover_attendance_period(texts, 2, rows) is None


def test_ocr_time_repair_preserves_original_spans():
    raw = "4 ven E 13:32 U 2l:21 T01P 7:00"
    events = extract_events(raw, repair_ocr=True)
    assert [(e.kind, e.time_str) for e in events] == [("E", "13:32"), ("U", "21:21")]
    assert raw[events[1].start:events[1].end] == "U 2l:21"
    assert len(extract_events(raw)) == 1
    assert extract_events("U 29:72", repair_ocr=True) == []


def test_weekday_conflict_cannot_create_a_false_short_shift():
    text = (
        "SITUAZIONE MENSILE PRESENZE\n2021 giugno\nMese chiuso\n"
        "4 ven E 13:32 U 2l:21\n4,, mar E 06:27 U 14:01\n"
    )
    result, events, pages, _, _ = parse_document_pages(
        document={"document": {"full_text": text}},
        source_context={"source_doc_json": "synthetic.json"},
        source_path=Path("synthetic"), max_unmatched_examples_per_file=10,
    )
    assert [(e["event_kind"], e["event_time_hhmm"]) for e in events] == [("E", "13:32"), ("U", "21:21")]
    assert pages[0]["decision"] == "error_day_weekday_mismatch"
    assert result["pages_error"] == 1


def test_pairing_keeps_sources_and_reports_rejected_cross_row(tmp_path):
    path = tmp_path / "events.csv"
    rows = []
    for kind, time, line in [("E", "06:00", "a"), ("U", "14:00", "a"), ("E", "15:00", "b"), ("U", "16:00", "c")]:
        rows.append({
            "event_kind": kind, "event_ts": f"2021-06-04 {time}:00",
            "source_employee": "Synthetic", "source_file_id": "pdf-1",
            "source_file_name": "attendance.pdf", "source_doc_json": "doc.json",
            "source_page_no": 1, "source_line_id": line,
            "source_event_ref": f"{line}-{kind}", "parser_id": "situazione_mensile",
        })
    pd.DataFrame(rows).to_csv(path, index=False)
    report = process_many_employee_events(
        [{"employee": "Synthetic", "files": [{"events_csv": str(path), "file_name": "events"}]}],
        output_dir=str(tmp_path / "pairs"),
    )
    assert report["status"] == "warning"
    assert report["stats"]["rows_unmatched_after_close"] == 2
    pairs = pd.read_csv(report["items"][0]["output_csv"])
    assert len(pairs) == 1
    assert pairs.loc[0, "file_id"] == "pdf-1"
    assert pairs.loc[0, "file_name"] == "attendance.pdf"
    assert pairs.loc[0, "entry_event_ref"] == "a-E"
    assert pairs.loc[0, "exit_event_ref"] == "a-U"


def test_extraction_report_exposes_missing_title(tmp_path):
    from tests.extract_events_manifest_fixtures import build_manifest_row

    row = build_manifest_row(
        tmp_path, employee="Synthetic", employee_id="s", file_id="f", file_name="attendance",
        full_text="SITUAZIONE MENSILE PRESENZE\nMese chiuso\n4 ven E 13:32 U 21:21",
        source_text_ref="synthetic.txt",
    )
    report = process_many_text_rows([row], input_dir=str(tmp_path), output_dir=str(tmp_path / "events"))
    assert report["status"] == "warning"
    assert report["issues"][0]["code"] == "error_missing_year_month"
    assert [e["time"] for e in report["issues"][0]["undated_events"]] == ["13:32", "21:21"]
    assert report["stats"]["pages_relevant"] == 1
    assert report["stats"]["coverage_ratio_relevant_pages"] == 0


def test_replacement_period_needs_exact_title_and_concordant_weekdays():
    rows = [SimpleNamespace(day=day, dow=dow, printed_date=None)
            for day, dow in [(1, "VE"), (2, "SA"), (3, "DO")]]
    title = "Stampa Cartellino Aprile 2016 Data e ora stampa 15/05/2022"
    assert reconsider_attendance_period({1: title}, 1, rows, (2002, 8)) == (2016, 4, "ocr_title_calendar")
    assert reconsider_attendance_period({1: title}, 1, rows, (2016, 4)) is None
    assert reconsider_attendance_period({1: title}, 1, rows[:2], (2002, 8)) is None
    assert reconsider_attendance_period({1: "Maggio 2016\n"+title}, 1, rows, (2002, 8)) is None
    assert reconsider_attendance_period({1: "Data e ora stampa 15/05/2022"}, 1, rows, (2002, 8)) is None
    rows[1].dow = "LU"
    assert reconsider_attendance_period({1: title}, 1, rows, (2002, 8)) is None
