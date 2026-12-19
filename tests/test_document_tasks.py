from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
from pathlib import Path
import sqlite3

from reportlab.pdfgen.canvas import Canvas

from core.documents.ocr_options import OcrOptions
from core.documents.options import ExtractDocumentsFromIndexOptions
from core.documents.runtime import run_extraction
from core.documents.task_workers import extract_range, read_page_checkpoint
from core.documents import task_workers
from core.documents.workers import extract_and_write


def make_pdf(pages=8, rows=60, title="MARZO 2024"):
    stream = BytesIO()
    canvas = Canvas(stream)
    for number in range(pages):
        canvas.drawString(20, 810, f"RIEPILOGO PRESENZE {title} pagina {number + 1}")
        for row in range(rows):
            canvas.drawString(20, 790 - row * 10, f"01/03/2024 08:00 14:00 dettaglio {row}")
        canvas.showPage()
    canvas.save()
    return stream.getvalue()


def prepare(tmp_path, data):
    source = tmp_path / "source.pdf"
    source.write_bytes(data)
    index = tmp_path / "source.index.json"
    index.write_text(json.dumps({
        "root_id": "local", "generated_at": "2026-11-28T00:00:00Z", "employee_count": 1,
        "files": {"local::sample": {"file_id": "local::sample", "file_name": "sample.pdf",
                                    "employee": "Test", "drive_path": str(source), "local": True}},
    }), encoding="utf-8")
    return source, ExtractDocumentsFromIndexOptions(
        out=str(tmp_path / "output"), index=str(index), included="included.json",
        excluded="excluded.json", extract_workers=2, download_workers=1,
        page_batch_size=1, page_parallel_threshold=2, max_in_flight=2,
    )


def test_one_pdf_is_processed_by_multiple_processes_and_matches_legacy_artifacts(tmp_path, monkeypatch):
    data = make_pdf(12)
    source, options = prepare(tmp_path, data)
    report = run_extraction(options, auto_load_creds=False, return_report=True)
    assert report["stats"]["succeeded"] == 1
    assert report["stats"]["peak_cpu_tasks"] == 2
    assert len({item["worker_pid"] for item in report["items"][0]["ranges"]}) == 2
    payload = json.loads((Path(options.out) / report["items"][0]["doc_json"]).read_bytes())
    legacy = extract_and_write(data, {"file_id": "local::sample", "employee": "Test"},
                               str(tmp_path / "legacy"), .72, .08)
    previous = json.loads((tmp_path / "legacy" / legacy["doc_json"]).read_bytes())
    assert payload["document"] == previous["document"]
    assert payload["layout"] == previous["layout"]
    assert [page["page_no"] for page in payload["layout"]["pages"]] == list(range(1, 13))
    assert not list((Path(options.out) / ".tasks/sources/documents").glob("*.pdf"))

    # The first run above exercises real spawned workers. Recovery assertions use
    # the identical task functions on threads to avoid repeating process startup.
    from core.documents import task_runtime
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)

    # A missing final artifact reuses range checkpoints, without extracting pages again.
    (Path(options.out) / report["items"][0]["doc_json"]).unlink()
    rebuilt = run_extraction(options, auto_load_creds=False, return_report=True)
    assert rebuilt["stats"].get("pages_executed", 0) == 0
    assert rebuilt["stats"]["tasks_reused"] >= 12

    # Same file ID, different content: invalidate affected extraction tasks automatically.
    source.write_bytes(make_pdf(3, title="APRILE 2024"))
    changed = run_extraction(options, auto_load_creds=False, return_report=True)
    assert changed["stats"]["pages_executed"] == 3
    updated = json.loads((Path(options.out) / changed["items"][0]["doc_json"]).read_bytes())
    assert "APRILE 2024" in updated["document"]["full_text"]

    # Scheduling and OCR implementation/settings changes preserve compatible artifacts.
    (Path(options.out) / changed["items"][0]["doc_json"]).unlink()
    rebatched = run_extraction(replace(options, page_batch_size=2),
                              auto_load_creds=False, return_report=True)
    assert rebatched["stats"]["pages_reused"] == 3
    assert rebatched["stats"]["pages_executed"] == 0
    modified = run_extraction(replace(options, min_normal_score=.95),
                             auto_load_creds=False, return_report=True)
    assert modified["stats"].get("pages_executed", 0) == 0
    assert modified["stats"]["skipped_included"] == 1


def test_range_retries_only_failed_or_corrupt_pages_and_survives_lost_range_manifest(tmp_path, monkeypatch):
    source = tmp_path / "source.pdf"
    source.write_bytes(make_pdf(3, rows=2))
    original = task_workers.extract_page_record
    calls = []

    def fail_one(page, **kwargs):
        calls.append(page.page_number)
        record = original(page, **kwargs)
        if page.page_number == 2:
            record["metadata"]["error"] = "ocr_timeout"
        return record

    root = tmp_path / "pages"
    monkeypatch.setattr(task_workers, "extract_page_record", fail_one)
    first = extract_range(str(source), 1, 3, str(root), OcrOptions(), .72, .08)
    assert first["task_state"] == "partial"
    monkeypatch.setattr(task_workers, "extract_page_record", original)
    resumed = extract_range(str(source), 1, 3, str(root), OcrOptions(), .72, .08)
    assert (resumed["pages_executed"], resumed["pages_reused"]) == (1, 2)
    assert read_page_checkpoint(root / "page-2.json")["metadata"]["error"] is None
    (root / "range-1-3.json").unlink()
    (root / "page-3.json").write_text("corrupt", encoding="utf-8")
    recovered = extract_range(str(source), 1, 3, str(root), OcrOptions(), .72, .08)
    assert (recovered["pages_executed"], recovered["pages_reused"]) == (1, 2)


def test_failure_is_journaled_and_reported_as_warning(tmp_path, monkeypatch):
    from core.documents import task_runtime
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    _, options = prepare(tmp_path, b"not a PDF")
    report = run_extraction(options, auto_load_creds=False, return_report=True)
    assert report["status"] == "warning"
    assert report["stats"]["failed"] == 1
    with sqlite3.connect(Path(options.out) / ".tasks/tasks.sqlite") as db:
        assert db.execute("SELECT state FROM tasks WHERE kind='inspect'").fetchone()[0] == "failed"


def test_extraction_failure_remains_visible_when_events_are_parsed(tmp_path):
    from core.events.extraction.service import process_many_text_rows
    from core.drive.io_json import write_json
    from tests.extract_events_manifest_fixtures import build_manifest_row

    row = build_manifest_row(
        tmp_path / "input", employee="Test", employee_id="emp-1", file_id="sample",
        file_name="giugno23.pdf", full_text="Header\n01 lu E 08:00 U 14:00 6 6 6\n",
        source_text_ref="Test/giugno23.txt",
    )
    artifact = tmp_path / "input" / row["doc_json"]
    document = json.loads(artifact.read_bytes())
    document["extraction"]["page_errors"] = [{"page_no": 1, "error": "ocr_timeout"}]
    write_json(str(artifact), document)
    report = process_many_text_rows([row], input_dir=str(tmp_path / "input"),
                                    output_dir=str(tmp_path / "events"))
    assert report["status"] == "warning"
    assert report["stats"]["pages_error"] == 1
    assert report["items"][0]["extraction_completeness"] == "partial"
    assert any(issue["code"] == "error_extraction" for issue in report["issues"])


def test_mixed_ocr_ranges_reconstruct_the_same_page_layout_and_blank_positions(tmp_path, monkeypatch):
    from tests.test_document_ocr import make_pdf as mixed_pdf, TSV
    from core.documents import ocr as engine
    from core.documents.page_extraction import extract_document_pages
    from core.documents.task_workers import assemble_document

    monkeypatch.setattr(engine, "check_tesseract", lambda _: "tesseract")
    monkeypatch.setattr(engine, "_run_tesseract", lambda *_: TSV)
    data = mixed_pdf("native", "scan", "blank")
    path = tmp_path / "mixed.pdf"
    path.write_bytes(data)
    options = ExtractDocumentsFromIndexOptions(
        out=str(tmp_path / "output"), index="", included="", excluded="",
        ocr=OcrOptions(enabled=True, engine="tesseract"),
    )
    dependencies = {str(number): extract_range(
        str(path), number, number, str(tmp_path / "checkpoints"), options.ocr, .72, .08,
    ) for number in range(1, 4)}
    result = assemble_document(
        {"file_id": "mixed", "employee": "Test"}, options,
        [(str(number), number, number) for number in range(1, 4)],
        "source-hash", "signature", None, "context", dependencies=dependencies,
    )
    canonical = json.loads(Path(result["artifact"]).read_bytes())
    sequential = extract_document_pages(data, min_normal_score=.72,
                                        min_score_delta=.08, ocr=options.ocr)
    assert canonical["layout"]["pages"] == sequential["layout"]["pages"]
    assert canonical["document"]["full_text"] == sequential["text"]
    assert [page["method"] for page in canonical["extraction"]["pages"]] == ["normal", "ocr", "blank"]


def test_single_download_worker_can_feed_two_extraction_workers(tmp_path, monkeypatch):
    from threading import Barrier
    from core.documents import task_runtime

    source, options = prepare(tmp_path, make_pdf(1, rows=2))
    second = tmp_path / "second.pdf"
    second.write_bytes(make_pdf(1, rows=2, title="APRILE 2024"))
    index = Path(options.index)
    payload = json.loads(index.read_text(encoding="utf-8"))
    payload["files"]["local::second"] = {
        "file_id": "local::second", "file_name": "second.pdf",
        "employee": "Test", "drive_path": str(second), "local": True,
    }
    index.write_text(json.dumps(payload), encoding="utf-8")

    # A barrier forces both independent ranges to run simultaneously. The old
    # one-document active window could never reach it with one download worker.
    barrier = Barrier(2, timeout=10)
    original = task_runtime.extract_range

    def synchronized_range(*args):
        barrier.wait()
        return original(*args)

    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    monkeypatch.setattr(task_runtime, "extract_range", synchronized_range)
    report = run_extraction(options, auto_load_creds=False, return_report=True)
    assert report["stats"]["succeeded"] == 2
    assert report["stats"]["peak_cpu_tasks"] == 2
    assert report["stats"]["peak_io_tasks"] == 1
    assert report["stats"]["pages_executed"] == 2
