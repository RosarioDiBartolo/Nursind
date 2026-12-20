"""S3 offline acceptance on synthetic assignments and copied Workspace data."""

import shutil
from concurrent.futures import ThreadPoolExecutor

import pytest

from core.documents import task_runtime
from core.documents.checkpoint_runtime import run_checkpoint_extract
from core.drive.io_json import write_json
from core.drive.scan.inventory import location
from core.pipeline.checkpoint_store import CheckpointStore
from core.semantic.parse_runtime import parse_config
from core.semantic.publication import read_documents, read_page
from core.semantic.source import adopt_existing, current_parsed
from core.workspace.store import Workspace
from tests.test_document_tasks import make_pdf
from tests.test_s2_workspace_sources import config
from test_workspace_update import two_documents


def prepare(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    source = tmp_path / "sample.pdf"
    source.write_bytes(make_pdf(2, rows=2))
    files = {
        f"local::{k}": dict(
            file_id=f"local::{k}",
            employee="Synthetic",
            local=True,
            drive_path=str(source),
            file_name=k + ".pdf",
            type="file",
        )
        for k in ("a", "b")
    }
    write_json(
        str(cfg.paths.scan_included_index),
        dict(root_id="root", generated_at="2026-01-01", employee_count=1, files=files),
    )
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    assert run_checkpoint_extract(cfg)["status"] == "ok"
    return cfg


def test_resume_before_commit(tmp_path, monkeypatch):
    from core.semantic import parse_checkpoints as runtime

    cfg = prepare(tmp_path, monkeypatch)
    root = cfg.paths.pipeline_root
    path, lot = location(root)
    ws = Workspace(path)
    original = CheckpointStore.confirm

    def interrupt(self, claim, *args, **kwargs):
        original(self, claim, *args, **kwargs)
        if claim.key.unit == "local::b":
            raise KeyboardInterrupt

    monkeypatch.setattr(CheckpointStore, "confirm", interrupt)
    with pytest.raises(KeyboardInterrupt):
        parse_config(cfg, False)
    with ws.transaction() as db:
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 1
    assert not ws.has_lot(lot)
    with pytest.raises(ValueError, match="pending"):
        current_parsed(root)
    monkeypatch.setattr(CheckpointStore, "confirm", original)
    parse_one = runtime.parse_one
    calls = []

    def count(root, row, *args):
        calls.append(row["file_id"])
        return parse_one(root, row, *args)

    monkeypatch.setattr(runtime, "parse_one", count)
    info = parse_config(cfg, False)
    assert calls == ["local::b"]
    assert info == current_parsed(root)
    docs = list(read_documents(root, "parsed"))
    assert len(docs) == 2
    assert not (root / "parsed/generations").exists()
    assert not list((root / "parsed").rglob("*.csv"))
    for doc in docs:
        page = doc["pages"][0]
        assert read_page(root, "parsed", doc["document_id"], page["page_ref"]) == page
    with monkeypatch.context() as patch:
        patch.setattr(runtime, "resolve_document", lambda *_: pytest.fail("opened Extract"))
        assert parse_config(cfg, False) == info
    assert parse_config(cfg, False, mode="verify") == info
    assert calls == ["local::b"]
    from core.semantic.merge import merge_integrations
    from core.semantic.downstream import filter_effective

    assert merge_integrations(root) == merge_integrations(root)
    assert filter_effective(root)
    cfg.step = lambda _: dict(only_incomplete_pages=True)
    assert parse_config(cfg, False)["document_hashes"].keys() == info["document_hashes"].keys()


def test_import_twice_restore_and_compare_every_field(tmp_path, monkeypatch):
    root, _, _ = two_documents(tmp_path)
    info = adopt_existing(root)
    expected = list(read_documents(root, "parsed"))
    from core.events.extraction import service

    monkeypatch.setattr(service, "parse_document_pages", lambda **kw: pytest.fail("parser"))
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", lambda **kw: pytest.fail("OCR"))
    path, lot = location(root)
    ws = Workspace(path)
    ws.import_lot(lot, root)
    ws.set_period(lot, expected[0]["pages"][0]["page_ref"], "2020-11")
    sources = ws.sources(lot)
    assert sources
    assert not ws.import_lot(lot, root)["changed"]
    assert ws.sources(lot) == sources
    copy = Workspace(shutil.copyfile(path, tmp_path / "backup.sqlite"))
    assert copy.read_parsed(lot) == (expected, info)
    assert copy.sources(lot) == sources
    assert copy.compose(lot) == ws.compose(lot)


def test_removed_document_detaches_only_its_sources(tmp_path):
    from core.semantic.publication import publish

    root, first, second = two_documents(tmp_path)
    path, lot = location(root)
    ws = Workspace(path)
    ws.import_lot(lot, root)
    original = ws.sources(lot)
    removed = {p["page_ref"] for p in second["pages"]}
    info = current_parsed(root)
    publish(root, "parsed", [first], {"parser_revision": info["parser_revision"]})
    assert ws.sync_lot(lot)["parsed_removed"] == 1
    assert ws.read_parsed(lot)[0] == [first]
    assert {s["id"] for s in ws.sources(lot)} == {
        s["id"] for s in original if s["ref"] not in removed
    }
    detached = ws.detached(lot)
    assert detached and all(s["reason"] == "page_missing" for s in detached)
    assert not ws.sync_lot(lot)["changed"]
    assert ws.detached(lot) == detached


def test_import_rejects_bad_receipt(tmp_path):
    from core.semantic.source import source_receipt

    root, _, _ = two_documents(tmp_path)
    info = adopt_existing(root)
    path, lot = location(root)
    ws = Workspace(path)
    import json

    receipt = source_receipt(root, info)
    content = json.loads(receipt.read_bytes())
    content["file_digests"]["events.csv"] = "invalid"
    write_json(str(receipt), content)
    with pytest.raises(ValueError, match="receipt"):
        ws.import_lot(lot, root)
    assert not ws.has_lot(lot)


def test_direct_conversion_and_selective_provenance(tmp_path, monkeypatch):
    from core.events.extraction import page_analysis, service
    from core.events.extraction.versioning import new_run, parser_config
    from core.semantic.direct_parse import PreviousDocument, parse_one
    from core.semantic.parsing import publish_parsed
    from tests.test_selective_event_pages import _fixture, _manifest

    row, output, _ = _fixture(tmp_path)
    folder = tmp_path / "documents"
    (tmp_path / "input").rename(folder)
    service.process_many_text_rows([row], input_dir=str(folder), output_dir=str(output))
    publish_parsed(tmp_path)
    (expected,) = read_documents(tmp_path, "parsed")
    direct, digest = parse_one(tmp_path, row, _manifest(output), 0)
    ws = Workspace(tmp_path / ".workspace.sqlite")
    ws.initialize()
    from core.workspace.store import dump

    with ws.transaction(write=True) as db:
        db.execute(
            "INSERT INTO lots VALUES(?,?,?,?)",
            ("test", dump(current_parsed(tmp_path)), str(tmp_path), "pending"),
        )
        ws._insert_baseline(db, "test", [direct])
    (direct,), _ = ws.read_parsed("test")
    assert direct == expected
    assert len(direct["pages"][0]["integration_context"]["protected_events"]) == 2

    seen = []
    original = page_analysis.choose_page_parser

    def track(*args, **kwargs):
        seen.append(args[3])
        return original(*args, **kwargs)

    monkeypatch.setattr(page_analysis, "choose_page_parser", track)
    retry = new_run(parser_config(5))
    retry["status"] = "complete"
    result, _ = parse_one(tmp_path, row, retry, 0, PreviousDocument(direct, digest), "retry")
    assert seen == [2]
    assert result["pages"][0] == expected["pages"][0]
    assert result["pages"][1]["page_record"]["parser_run"]["run_id"] == retry["run_id"]


def test_changed_extract_failed_activation_and_retry(tmp_path, monkeypatch):
    from core.semantic import parse_checkpoints as runtime
    from core.pipeline.checkpoint_modes import ExecutionMode
    from core.pipeline.checkpoint_store import require_complete

    cfg = config(tmp_path)
    files = {}
    for key in ("a", "b"):
        source = tmp_path / (key + ".pdf")
        source.write_bytes(make_pdf(1, rows=2, title=key))
        files[key] = dict(
            file_id=key,
            employee="Synthetic",
            local=True,
            drive_path=str(source),
            file_name=source.name,
            type="file",
        )
    write_json(
        str(cfg.paths.scan_included_index),
        dict(root_id="root", generated_at="2026-01-01", employee_count=1, files=files),
    )
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    assert run_checkpoint_extract(cfg)["status"] == "ok"
    before = parse_config(cfg, False)
    root = cfg.paths.pipeline_root
    path, lot = location(root)
    ws = Workspace(path)
    (tmp_path / "a.pdf").write_bytes(make_pdf(2, rows=2, title="updated"))
    assert run_checkpoint_extract(cfg, mode=ExecutionMode.REFRESH)["status"] == "ok"
    with ws.transaction() as db, pytest.raises(ValueError, match="incompleto"):
        require_complete(db, lot)
    seen = []
    original = runtime.parse_one

    def track(root, row, *args):
        seen.append(row["file_id"])
        return original(root, row, *args)

    def fail(*args, **kwargs):
        raise RuntimeError("activation stopped")

    monkeypatch.setattr(runtime, "parse_one", track)
    with monkeypatch.context() as patch:
        patch.setattr(Workspace, "_rebuild", fail)
        with pytest.raises(RuntimeError, match="activation stopped"):
            parse_config(cfg, False)
    assert ws.read_parsed(lot)[1] == before
    with pytest.raises(ValueError, match="pending"):
        current_parsed(root)
    after = parse_config(cfg, False)
    assert after == current_parsed(root)
    assert seen == ["a"]
    assert (
        sum(before["document_hashes"].get(k) == v for k, v in after["document_hashes"].items()) == 1
    )
