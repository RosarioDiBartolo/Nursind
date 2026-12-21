"""M1 acceptance on isolated fixtures and the normal Extract entry point."""

from concurrent.futures import ThreadPoolExecutor
from io import StringIO
import json
import logging
from pathlib import Path
from queue import Queue
import subprocess
import sys
import time

from core.documents import task_runtime, task_workers
from core.documents.checkpoint_runtime import run_checkpoint_extract
from core.drive.io_json import write_json
from core.pipeline.stage_monitor import StageMonitor
from core.pipeline.progress_view import format_snapshot
from tests.test_collect_pdfs import inventory, local
from tests.test_document_tasks import make_pdf
from tests.test_s2_workspace_sources import config


def test_snapshot_tracks_real_tasks_and_stale_eta(tmp_path, monkeypatch, caplog):
    now = [0.0]
    monitor = StageMonitor("extract_documents", "synthetic", tmp_path, clock=lambda: now[0])
    monitor.events = Queue()
    monitor.plan(6, 8, 2, io=1, cpu=4)
    monitor.slots(cpu=4)
    for task in ("a", "b"):
        monitor.events.put(("start", task, ("same-document", "cpu", "worker"), now[0]))
    active = monitor.snapshot()
    assert active["documents"]["active"] == 1
    assert active["documents"]["queued"] == 5
    assert active["slots"]["cpu"] == {"assigned": 4, "limit": 4}
    assert active["last_document_seconds"] is None
    monitor.events.put(("page", "a", "native", now[0]))
    monitor.events.put(("page", "b", "ocr", now[0]))
    monitor.events.put(("page", "b", "reused", now[0]))
    monitor.events.put(("stop", "a", None, now[0]))
    now[0] = 2
    working = monitor.snapshot()
    assert working["pages"] == dict(native=1, ocr=1, reused=1, failed=0, blank=0)
    assert working["documents"]["completed"] == 0 and working["documents"]["active"] == 1
    assert working["eta_seconds"] is None
    monitor.events.put(("stop", "b", None, now[0]))
    for key, outcome in zip("abc", ("new", "reused", "failed")):
        now[0] += 2
        monitor.document(key, outcome)
    now[0] += 1
    assert monitor.snapshot()["eta_seconds"] == 6
    now[0] += 15
    with caplog.at_level(logging.INFO):
        monitor.emit("heartbeat")
    stalled = json.loads(monitor.path.read_bytes())
    assert stalled["eta_seconds"] is None and stalled["last_document_seconds"] == 16
    assert format_snapshot(stalled) in caplog.messages[-1]

    class Terminal(StringIO):
        def isatty(self):
            return True

    terminal = Terminal()
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stderr", terminal)
        patch.setenv("COLUMNS", "2000")
        monitor.emit("heartbeat")
        monitor.emit("fine", "cancelled")
    assert format_snapshot(stalled) in terminal.getvalue()
    assert "stato=cancelled" in terminal.getvalue()
    assert json.loads(monitor.path.read_bytes())["status"] == "cancelled"


def write_extract_inventory(cfg, files):
    write_json(str(cfg.paths.scan_included_index), {
        "root_id": cfg.drive_root_id,
        "generated_at": "2026-01-01",
        "employee_count": 1,
        "files": files,
    })


def test_extract_heartbeat_pages_before_document_and_partial_report(tmp_path, monkeypatch, caplog):
    cfg = config(tmp_path)
    cfg.step = lambda _: {"extract_workers": 2, "download_workers": 1, "page_batch_size": 2,
                         "page_parallel_threshold": 2, "ocr": {"enabled": False}}
    source = tmp_path / "synthetic.pdf"
    source.write_bytes(make_pdf(4, rows=2))
    write_extract_inventory(cfg, {"local::synthetic": {**local(source), "file_name": source.name}})
    path = cfg.paths.pipeline_root / "extract_documents/progress.json"
    caplog.set_level(logging.INFO)
    original = task_workers.extract_page_record
    observed = []

    def delayed(page, **kwargs):
        if page.page_number == 2:
            time.sleep(15.1)
            observed.append(json.loads(path.read_bytes()))
        record = original(page, **kwargs)
        if page.page_number == 2:
            record["metadata"]["error"] = "synthetic_page_error"
        return record

    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    monkeypatch.setattr(task_workers, "extract_page_record", delayed)
    result = run_checkpoint_extract(cfg)
    assert result["status"] == "warning"
    live, = observed
    assert live["elapsed_seconds"] <= 15
    assert live["documents"]["completed"] == 0 and live["documents"]["active"] == 1
    assert live["pages"]["native"] >= 1 and live["last_document_seconds"] is None
    assert live["eta_seconds"] is None
    assert any("heartbeat" in msg and format_snapshot(live) in msg for msg in caplog.messages)
    final = json.loads(path.read_bytes())
    assert final["status"] == "partial" and final["documents"]["partial"] == 1
    assert final["pages"]["failed"] == 1 and final["pages"]["native"] == 3
    assert Path(final["report"]).is_file()
    assert "synthetic.pdf" not in caplog.text

    monkeypatch.setattr(task_workers, "extract_page_record", original)
    assert run_checkpoint_extract(cfg)["status"] == "ok"
    repaired = json.loads(path.read_bytes())
    assert repaired["retry_attempts"] == 1 and repaired["pages"]["reused"] == 3
    assert repaired["status"] == "success"


def test_extract_cli_modes_and_process_signals(tmp_path):
    source = tmp_path / "test.pdf"
    source.write_bytes(make_pdf(2, rows=2))
    cfg = inventory(tmp_path, {"local::test": {**local(source), "file_name": source.name}})
    root = Path(__file__).resolve().parents[1]
    command = [sys.executable, str(root / "src/scripts/extract_documents.py"),
               "--run", str(tmp_path / "runs/block")]
    for flags in ([], ["--verbose"], ["--json"]):
        result = subprocess.run(command + flags, cwd=root, capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
        path = cfg.paths.pipeline_root / "extract_documents/progress.json"
        state = json.loads(path.read_bytes())
        assert state["status"] == "success"
        assert "fine" in result.stderr and str(path) in result.stderr
        assert source.name not in result.stderr and "private" not in result.stderr
        assert "heartbeat" not in result.stdout
        if not flags:
            assert state["pages"]["native"] == 2 and state["documents"]["new"] == 1
        else:
            assert state["coverage"] == dict(available=1, total=1)
        if flags == ["--json"]:
            obj = json.loads(result.stdout)
            assert obj["lots"]["A"]["outcomes"][0]["progress"] == str(path)
        else:
            assert len(result.stdout.splitlines()) == 1
            assert str(path) in result.stdout
            assert not result.stdout.startswith("{")


def test_extract_cancellation_keeps_unfinished_documents_pending(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    source = tmp_path / "test.pdf"
    source.write_bytes(make_pdf(1, rows=2))
    write_extract_inventory(cfg, {"local::test": {**local(source), "file_name": source.name}})
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(task_runtime, "inspect_pdf", interrupted)
    result = run_checkpoint_extract(cfg)
    assert result["status"] == "interrupted"
    state = json.loads(Path(result["progress"]).read_bytes())
    assert state["status"] == "cancelled"
    assert state["documents"]["queued"] == 1
    assert state["documents"]["completed"] == state["documents"]["active"] == 0
