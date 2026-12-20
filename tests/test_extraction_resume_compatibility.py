from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
from pathlib import Path

from core.documents import service, task_runtime, task_workers
from core.documents.checkpoint_history import legacy_journal_directories
from core.documents.ocr_options import OcrOptions
from core.documents.runtime import run_extraction
from core.drive.io_json import write_json
from core.drive.text_extraction_csv import build_doc_json_rel_path, load_text_extraction_rows
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_graph import Task
from core.pipeline.task_store import TaskStore
from tests.test_document_tasks import make_pdf, prepare


def run(options):
    return run_extraction(options, auto_load_creds=False, return_report=True)


def setup_threads(monkeypatch):
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)


def test_resume_mixed_implementations_without_invalidating_ocr(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    source, options = prepare(tmp_path, make_pdf(3, rows=2))
    options = replace(options, page_batch_size=3)
    original = task_workers.extract_page_record
    calls = []

    def interrupted(page, **kwargs):
        calls.append(page.page_number)
        record = original(page, **kwargs)
        if page.page_number == 1:
            # Successful OCR, including legitimate fallback, is reusable evidence.
            record["metadata"].update(method="ocr", ocr_engine="tesseract", ocr_fallback=True)
        else:
            record["metadata"]["error"] = "ocr_timeout"
        return record

    monkeypatch.setattr(service, "extraction_signature", lambda _: "v1")
    monkeypatch.setattr(task_workers, "extract_page_record", interrupted)
    first = run(options)
    assert first["status"] == "warning"
    assert first["stats"]["partial_documents"] == 1
    assert calls == [1, 2, 3]
    artifact = Path(options.out) / first["items"][0]["doc_json"]
    calls.clear()

    def recovered(page, **kwargs):
        calls.append(page.page_number)
        return original(page, **kwargs)

    monkeypatch.setattr(service, "extraction_signature", lambda _: "v2")
    monkeypatch.setattr(task_workers, "extract_page_record", recovered)
    resumed = run(replace(options, ocr=OcrOptions(threads=4), extract_workers=1))
    assert resumed["status"] == "ok"
    assert calls == [2, 3]
    assert resumed["stats"]["pages_reused"] == 1
    assert resumed["stats"]["pages_executed"] == 2
    pages = json.loads(artifact.read_bytes())["extraction"]["pages"]
    assert [p["ocr_provenance"]["implementation_signature"] for p in pages] == ["v1", "v2", "v2"]
    assert [p["ocr_provenance"]["configuration"]["threads"] for p in pages] == [1, 4, 4]
    before = artifact.read_bytes()
    monkeypatch.setattr(service, "extraction_signature", lambda _: "v3")
    complete = run(replace(options, min_normal_score=.99, ocr=OcrOptions(threads=8)))
    assert complete["stats"]["skipped_included"] == 1
    assert complete["stats"]["pages_executed"] == 0
    assert artifact.read_bytes() == before

    # Current parser reads a mixed-version canonical document unchanged.
    from core.events.extraction.service import process_many_text_rows
    rows = list(load_text_extraction_rows(options.out).values())
    parsed = process_many_text_rows(rows, input_dir=options.out, output_dir=str(tmp_path / "parsed"))
    assert parsed["stats"]["files_processed"] == 1


def test_old_opaque_namespace_recovers_interrupted_pages(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    source, options = prepare(tmp_path, make_pdf(3, rows=2))
    root = Path(options.out) / ".tasks"
    source_hash = file_digest(source)
    legacy = root / "pages" / fingerprint(["local::sample", source_hash, fingerprint("old-code"), None])
    # Old worker saved one page; it died before updating a range receipt.
    task_workers.extract_range(str(source), 1, 1, str(legacy), options.ocr, .72, .08)
    (legacy / "range-1-1.json").unlink()
    cp = legacy / "page-1.json"
    payload = json.loads(cp.read_bytes())
    payload.pop("contract")
    payload["record"]["metadata"]["method"] = "ocr"
    payload["sha256"] = fingerprint(payload["record"])
    write_json(str(cp), payload)
    # A previous document in the same lot exposes the old signature.
    docs = Path(options.out) / "docs"
    docs.mkdir(parents=True)
    write_json(str(docs / "historical.json"), {"extraction": {"signature": fingerprint("old-code")}})
    report = run(options)
    assert report["stats"]["pages_reused"] == 1
    assert report["stats"]["pages_executed"] == 2
    assert cp.is_file()
    body = json.loads((Path(options.out) / report["items"][0]["doc_json"]).read_bytes())
    assert body["extraction"]["pages"][0]["ocr_provenance"]["implementation_signature"] == fingerprint("old-code")
    assert body["extraction"]["pages"][0]["ocr_provenance"]["configuration"] is None


def test_journal_recovers_legacy_range_without_known_signature(tmp_path):
    root = tmp_path / ".tasks"
    pages = root / "pages" / "opaque"
    pages.mkdir(parents=True)
    manifest = pages / "range-1-1.json"
    write_json(str(manifest), {"pages": []})
    store = TaskStore(root / "tasks.sqlite")
    try:
        acquire = fingerprint(["acquire", "local::sample"])
        for task, result in [
            (Task(acquire, "acquire", lambda: None), {"path": "snapshot", "sha256": "source"}),
            (Task("inspect", "inspect", lambda: None, dependencies=(acquire,)), {"path": "snapshot"}),
            (Task("range", "extract_pages", lambda: None, dependencies=("inspect",)), {"artifact": str(manifest)}),
        ]:
            store.start(task, "inputs")
            store.finish(task.key, "completed", result)
        store.db.execute("UPDATE tasks SET identity_json=NULL")
        store.db.commit()
        docs = [{"file_id": "local::sample"}]
        assert legacy_journal_directories(store, root, docs) == {("local::sample", "source"): {str(pages.resolve())}}
        store.start(Task(acquire, "acquire", lambda: None), "new")
        store.finish(acquire, "completed", {"path": "snapshot", "sha256": "changed"})
        assert legacy_journal_directories(store, root, docs) == {}
    finally:
        store.close()


def test_explicit_document_and_page_refresh_preserves_unselected(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    source, options = prepare(tmp_path, make_pdf(3, rows=2))
    second = tmp_path / "second.pdf"
    second.write_bytes(make_pdf(1, rows=2))
    index = json.loads(Path(options.index).read_bytes())
    index["files"]["local::second"] = {
        "file_id": "local::second", "file_name": "second.pdf", "employee": "Test",
        "drive_path": str(second), "local": True,
    }
    write_json(options.index, index)
    assert run(options)["stats"]["pages_executed"] == 4
    first_path = Path(options.out) / build_doc_json_rel_path("local::sample")
    other_path = Path(options.out) / build_doc_json_rel_path("local::second")
    other_bytes = other_path.read_bytes()
    first_bytes = first_path.read_bytes()
    monkeypatch.setattr(service, "extraction_signature", lambda _: "new-ocr")
    report = run(replace(options, file_ids=("local::sample",), reprocess_included=True))
    assert report["stats"]["pages_executed"] == 3
    assert other_path.read_bytes() == other_bytes
    assert any(p.read_bytes() == first_bytes for p in (Path(options.out) / ".backups/documents").rglob("*.json"))
    refreshed = run(replace(options, reprocess_pages={"local::sample": (2,)}))
    assert refreshed["stats"]["pages_executed"] == 1
    assert refreshed["stats"]["pages_reused"] == 2
    assert other_path.read_bytes() == other_bytes
    assert set(load_text_extraction_rows(options.out)) == {"local::sample", "local::second"}
    stable = run(options)
    assert stable["stats"]["skipped_included"] == 2


def test_orphan_completed_document_is_adopted_after_index_interruption(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    _, options = prepare(tmp_path, make_pdf(2, rows=2))
    first = run(options)
    path = Path(options.out) / first["items"][0]["doc_json"]
    data = path.read_bytes()
    # Hard interruption after the task journal was committed, before the manifest.
    (Path(options.out) / "included.json").unlink()
    resumed = run(options)
    assert resumed["stats"]["documents_reused"] == 1
    assert resumed["stats"]["pages_executed"] == 0
    assert data == path.read_bytes()

def test_normal_progress_reports_stalled_workers_and_partial_outcome(tmp_path, monkeypatch, caplog):
    import logging
    import time
    from functools import partial
    from core.pipeline.completion import completed_with_progress

    setup_threads(monkeypatch)
    _, options = prepare(tmp_path, make_pdf(1, rows=2))
    original = task_workers.extract_page_record

    def slow_failure(page, **kwargs):
        time.sleep(.08)
        record = original(page, **kwargs)
        record["metadata"]["error"] = "mock_timeout"
        return record

    monkeypatch.setattr(task_workers, "extract_page_record", slow_failure)
    monkeypatch.setattr(task_runtime, "completed_with_progress", partial(completed_with_progress, interval=.01))
    with caplog.at_level(logging.INFO):
        report = run_extraction(options, auto_load_creds=False, configure_logging=False, return_report=True)
    assert report["status"] == "warning"
    assert "Waiting for document tasks" in caplog.text
    assert "Extraction warning |" in caplog.text
    assert "report=" in caplog.text


def test_cli_default_verbose_and_json_for_partial_extraction(tmp_path, monkeypatch, capsys):
    from core.semantic import cli

    monkeypatch.setattr(cli, "select_lots", lambda *_: {"lot": tmp_path})
    monkeypatch.setattr(cli, "setup_logging", lambda *_: None)

    def action(_):
        return {"outcomes": [{"step": "extract_documents", "status": "warning",
                              "stats": {"succeeded": 1, "failed": 1, "pages_reused": 3},
                              "report": str(tmp_path / "report.json")}]}

    for extra in ([], ["--verbose"], ["--json"]):
        code = cli.lot_command("Extraction", action, ["--run", str(tmp_path), *extra])
        out = capsys.readouterr().out
        assert code == 2
        if extra == ["--json"]:
            body = json.loads(out)
            assert body["partial_lots"] == ["lot"]
            assert body["lots"]["lot"]["outcomes"][0]["stats"]["pages_reused"] == 3
        else:
            assert "failed=1" in out and "pages_reused=3" in out and "report.json" in out
            assert not out.startswith("{")

def test_remote_complete_document_reuses_old_signature_but_checks_revision(tmp_path, monkeypatch):
    from threading import Event
    from core.documents.acquisition import DiskAcquisition
    from core.documents.workers import extract_and_write

    out = tmp_path / "output"
    doc = {"file_id": "remote-sample", "file_name": "sample.pdf",
           "employee": "Test", "employee_id": None, "drive_path": "remote/path",
           "local": False, "source_kind": "drive_pdf"}
    data = make_pdf(1, rows=2)
    revision = {"version": "1"}
    result = extract_and_write(data, doc, str(out), .72, .08, provenance={
        "signature": "old-ocr", "source_sha256": __import__("hashlib").sha256(data).hexdigest(),
        "source_revision": fingerprint([revision, None]),
    })
    relative = result["doc_json"]
    store = TaskStore(out / ".tasks/tasks.sqlite")
    store.start(Task("old", "assemble", lambda: None), "inputs")
    store.finish("old", "completed", {"artifact": str(out / relative)})
    store.close()
    acq = DiskAcquisition(out / ".tasks/sources", None, Event(), out=str(out), signature="new-ocr")
    monkeypatch.setattr(acq, "_revision", lambda _: revision)
    doc.update(existing_doc_json=relative, _indexed=True)
    original = tmp_path / "old.pdf"
    original.write_bytes(data)
    monkeypatch.setattr(acq, "_remote_file", lambda _: original)
    assert acq.acquire(doc)["canonical_result"]["reused_document"]
    revision = {"version": "2"}
    downloaded = tmp_path / "new.pdf"
    downloaded.write_bytes(make_pdf(1, rows=3))
    monkeypatch.setattr(acq, "_remote_file", lambda _: downloaded)
    assert acq.acquire(doc)["sha256"] == file_digest(downloaded)


def test_selective_refresh_refuses_expanding_complete_document_without_checkpoints(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    _, options = prepare(tmp_path, make_pdf(3, rows=2))
    report = run(options)
    path = Path(options.out) / report["items"][0]["doc_json"]
    before = path.read_bytes()
    for checkpoint in (Path(options.out) / ".tasks/pages").rglob("page-1.json"):
        checkpoint.unlink()
    rejected = run(replace(options, reprocess_pages={"local::sample": (2,)}))
    assert rejected["status"] == "warning"
    assert rejected["stats"]["pages_executed"] == 0
    assert path.read_bytes() == before
    assert "local::sample" in load_text_extraction_rows(options.out)
    assert run(options)["stats"]["skipped_included"] == 1

def test_resume_unpublished_forced_generation_even_if_old_doc_is_complete(tmp_path, monkeypatch):
    from core.documents.versioning import PAGE_CHECKPOINT_CONTRACT
    setup_threads(monkeypatch)
    source, options = prepare(tmp_path, make_pdf(3, rows=2))
    report = run(options)
    path = Path(options.out) / report["items"][0]["doc_json"]
    before = path.read_bytes()
    root = Path(options.out) / ".tasks"
    base = ["local::sample", file_digest(source), PAGE_CHECKPOINT_CONTRACT, "forced-generation"]
    directory = root / "pages" / fingerprint(base)
    # Force range began before a hard interruption. One new reading is durable.
    store = TaskStore(root / "tasks.sqlite")
    store.start(Task("interrupted-force", "extract_pages", lambda: None,
                     identity=[base, 1, 3]), "force")
    store.close()
    task_workers.extract_range(str(source), 1, 1, str(directory), options.ocr,
                               .72, .08, provenance={"implementation_signature": "forced-v1",
                                                       "configuration": {"enabled": False}})
    assert path.read_bytes() == before
    resumed = run(options)
    assert resumed["stats"]["skipped_included"] == 0
    assert resumed["stats"]["pages_reused"] == 1
    assert resumed["stats"]["pages_executed"] == 2
    assert json.loads(path.read_bytes())["extraction"]["pages"][0]["ocr_provenance"]["implementation_signature"] == "forced-v1"
    assert run(options)["stats"]["skipped_included"] == 1

def test_unverified_blank_reading_is_retried_not_sealed(tmp_path, monkeypatch):
    setup_threads(monkeypatch)
    _, options = prepare(tmp_path, make_pdf(2, rows=2))
    original = task_workers.extract_page_record

    def incomplete(page, **kwargs):
        record = original(page, **kwargs)
        if page.page_number == 2:
            record["metadata"].update(method="blank", blank_verified=False)
            record["text"] = ""
        return record

    monkeypatch.setattr(task_workers, "extract_page_record", incomplete)
    first = run(options)
    assert first["status"] == "warning"
    assert first["items"][0]["page_errors"][0]["page_no"] == 2
    monkeypatch.setattr(task_workers, "extract_page_record", original)
    second = run(options)
    assert second["status"] == "ok"
    assert second["stats"]["pages_reused"] == 1
    assert second["stats"]["pages_executed"] == 1
