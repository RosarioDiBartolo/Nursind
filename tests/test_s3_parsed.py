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


def test_d5_semantic_pages_reach_parsed(tmp_path, monkeypatch, capsys):
    from io import BytesIO
    from reportlab.pdfgen.canvas import Canvas

    cfg = config(tmp_path)
    output = BytesIO()
    canvas = Canvas(output)
    for lines in (
        ("4 ven E 13:32 U 21:21",),
        ("2021 giugno", "4 ven E 13:32 U 21:21", "4 mar E 06:27 U 14:01"),
        ("2021 giugno", "7 lun E 08:00 U 15:00"),
    ):
        for index, line in enumerate(("SITUAZIONE MENSILE PRESENZE", *lines)):
            canvas.drawString(20, 810 - 20 * index, line)
        canvas.showPage()
    canvas.save()
    files = {}
    for key, data in (("a", output.getvalue()), ("b", make_pdf(1, rows=2))):
        source = tmp_path / (key + ".pdf")
        source.write_bytes(data)
        files[key] = dict(file_id=key, employee="Synthetic", local=True,
                          drive_path=str(source), file_name=source.name, type="file")
    write_json(str(cfg.paths.scan_included_index),
               dict(root_id="root", generated_at="2026-01-01", employee_count=1, files=files))
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    assert run_checkpoint_extract(cfg)["status"] == "ok"

    import json
    from pathlib import Path
    from core import config as config_module
    from core.semantic import cli

    root = cfg.paths.pipeline_root
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "src/scripts"))
    from parse_documents import main

    monkeypatch.setattr(cli, "select_lots", lambda *_: {"lot": root})
    monkeypatch.setattr(config_module, "load_lot_config", lambda _: cfg)
    for flags in ([], ["--verbose"], ["--json"]):
        assert main(["--run", str(tmp_path), "--lot", "lot", *flags]) == 0
        stdout = capsys.readouterr().out
        if flags == ["--json"]:
            assert json.loads(stdout)["lots"]["lot"]["stage"] == "parsed"
        else:
            assert len(stdout.splitlines()) == 1 and "manifest=" in stdout
    docs = {doc["pages"][0]["page_record"]["source_file_id"]: doc
            for doc in read_documents(root, "parsed")}
    assert set(docs) == {"a", "b"}
    missing, mismatch, valid = docs["a"]["pages"]
    assert missing["page_record"]["decision"] == "error_missing_year_month"
    assert mismatch["page_record"]["decision"] == "error_day_weekday_mismatch"
    assert [len(p["integration_context"]["protected_events"]) for p in (missing, mismatch, valid)] == [0, 2, 2]
    for page in (missing, mismatch):
        assert page["quality"]["functional_state"] in {"REVIEW_REQUIRED", "BLOCKED"}
        assert page["gaps"]
        assert page["diagnostics"]["parser_trace"]
    path, lot = location(root)
    ws = Workspace(path)
    filters = {"state": ["REVIEW_REQUIRED", "BLOCKED"]}
    explorer = ws.pages(lot, stage="parsed", filters=filters)
    wanted = {missing["page_ref"], mismatch["page_ref"]}
    assert wanted <= {row["ref"] for row in explorer["rows"]}
    selection = ws.prepare_page_selection(lot, stage="parsed", filters=filters,
                                          expected=explorer["revision"])
    assert wanted <= {assignment["page_ref"] for assignment in selection["assignments"]}
    from core.integration.workspace_review import select_review

    eligible = {page["page_ref"] for page in (missing, mismatch)
                if page["quality"]["functional_state"] == "REVIEW_REQUIRED"}
    selected = select_review(ws, lot)
    assert eligible and eligible <= {row["page_ref"] for row in selected["assignments"]}


def test_d5_structural_failure_continues_and_resumes(tmp_path, monkeypatch, caplog):
    import logging
    from time import sleep

    from core.semantic import direct_parse, parse_checkpoints as runtime
    from core.pipeline.progress import progress_operation

    cfg = prepare(tmp_path, monkeypatch)
    baseline = parse_config(cfg, False)
    root = cfg.paths.pipeline_root
    path, lot = location(root)
    ws = Workspace(path)
    cfg.step = lambda _: {"max_unmatched_examples_per_file": 6}
    original = direct_parse._process_one_document
    calls = []

    def fail_first(row, **kwargs):
        calls.append(row["file_id"])
        if row["file_id"] == "local::a":
            sleep(0.08)
            raise OSError("private input details")
        return original(row, **kwargs)

    def accelerated_progress(stage, **kwargs):
        return progress_operation(stage, interval=0.02, **kwargs)

    monkeypatch.setattr(runtime, "progress_operation", accelerated_progress)
    caplog.set_level(logging.INFO)
    with monkeypatch.context() as patch:
        patch.setattr(direct_parse, "_process_one_document", fail_first)
        with pytest.raises(ValueError, match="Parse parziale.*falliti=1"):
            parse_config(cfg, False)
    assert calls == ["local::a", "local::b"]
    assert ws.read_parsed(lot)[1] == baseline
    with ws.transaction() as db:
        assert dict(db.execute(
            "SELECT unit,error FROM checkpoint_units WHERE lot=? AND step=?",
            (lot, runtime.STEP),
        )) == {"local::a": "OSError", "local::b": None}
    assert "heartbeat" in caplog.text and "analisi layout ed evidenze" in caplog.text
    assert "stato=partial" in caplog.text and "private input details" not in caplog.text

    calls.clear()

    def track(row, **kwargs):
        calls.append(row["file_id"])
        return original(row, **kwargs)

    monkeypatch.setattr(direct_parse, "_process_one_document", track)
    published = parse_config(cfg, False)
    assert published != baseline
    assert published == parse_config(cfg, False)
    assert calls == ["local::a"]


def test_approved_ocr_overlay_updates_parse_once_without_touching_extract(tmp_path, monkeypatch):
    import json
    from core.documents.checkpoint_runtime import resolve_document
    from core.events.extraction.ocr_recovery_overlay import SCHEMA,apply_overlay
    from core.pipeline.fingerprints import fingerprint
    from core.semantic import parse_checkpoints as runtime
    cfg=prepare(tmp_path,monkeypatch); root=cfg.paths.pipeline_root; _,lot=location(root)
    before=parse_config(cfg,False)
    receipt=resolve_document(root,'local::a'); document=receipt['document']; raw=document.read_bytes(); payload=json.loads(raw)
    layout=payload['layout']['pages'][0]; word=next(w for w in layout['words'] if w['text']=='08:00')
    entry={'identity':{'lot':lot,'file_id':'local::a','source_digest':receipt['source_sha256'],'document':receipt['doc_json'],'page_no':1,'layout_digest':fingerprint(layout)},
           'word_index':word['word_index'],'original':'08:00','bbox':[word[k] for k in ('x0','y0','x1','y1')],
           'kind':'visual_change','proposed':'08:15','clock_confidence':96,'review_ref':'synthetic'}
    expected=apply_overlay(payload,[entry],source_doc=receipt['doc_json'])
    write_json(str(root/'ocr_recovery/approved.json'),{'schema':SCHEMA,'lot':lot,'edits':[entry]})
    calls=[]; original=runtime.parse_one
    def track(r,row,*args,**kwargs):
        calls.append(row['file_id']);return original(r,row,*args,**kwargs)
    monkeypatch.setattr(runtime,'parse_one',track)
    after=parse_config(cfg,False)
    assert calls==['local::a'] and after['generation']!=before['generation']
    assert document.read_bytes()==raw
    docs=list(read_documents(root,'parsed'))
    changed=next(d for d in docs if d['pages'][0]['page_record']['source_file_id']=='local::a')
    assert changed['pages'][0]['diagnostics']['layout_revision']==fingerprint(expected['layout']['pages'][0])
    assert parse_config(cfg,False)==after and calls==['local::a']
