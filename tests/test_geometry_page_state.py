from contextlib import closing
import json
import logging
import sqlite3
import subprocess
import sys
import time
import zlib
from pathlib import Path

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace import expected_punch_gaps as geometry
from core.workspace.canonical_page_state import POLICY, sealed_projection_row, state_aliases
from core.workspace.canonical_projection_materializer import document_state_rows, project_state_row
from core.workspace.geometry_page_state import reconcile_geometry_shadow
from test_operational_geometry_gaps import sample


def _row(ref, **fields):
    return dict(ref=ref, page=1, source_sha256="a" * 64, state="READY", events=1,
                delivery_gap=False, delivery_counts={}, review_status="not_reviewed") | fields


@pytest.fixture
def snapshot(tmp_path, monkeypatch):
    path = tmp_path / "copy-shadow.sqlite"
    records = {}
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE metadata(key PRIMARY KEY,value);
            INSERT INTO metadata VALUES('revision',7);
            CREATE TABLE detail_projection(lot,ref,payload);
            CREATE TABLE explorer_projection(lot,ref,stage,payload,ready);
            CREATE TABLE ready_projection(lot,ref,entity_id,payload);
        """)
        db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (POLICY,))
        for ref in ("a", "b", "protected", "reviewed", "pending", "closed", "clean"):
            page, record = sample()
            page.update(page_ref=ref, page_record=dict(source_digest="a" * 64, page_no=1))
            record.update(lot="lot", ref=ref, effective_page_sha256=fingerprint(page))
            if ref == "clean":
                record["candidates"] = []
            records[ref] = record
            packed = zlib.compress(json.dumps(dict(page=page)).encode())
            db.execute("INSERT INTO detail_projection VALUES('lot',?,?)", (ref, packed))
            db.execute("INSERT INTO ready_projection VALUES('lot',?,'event','unchanged')", (ref,))
            fields = {
                "reviewed": dict(review_status="ok"),
                "pending": dict(delivery_gap=True, delivery_counts=dict(critical=1)),
                "closed": dict(state="CLOSED_WITH_LIMITATIONS"),
            }.get(ref, {})
            for stage in ("parsed", "effective"):
                row = project_state_row(_row(ref, **fields), stage, history_protected=ref == "protected",
                                        published_delivery=stage == "effective")
                db.execute("INSERT INTO explorer_projection VALUES('lot',?,?,?,1)", (ref, stage, json.dumps(row)))
    monkeypatch.setattr(geometry, "assess_page", lambda page, *_: records[page["page_ref"]])
    cache = geometry.cache_path(path)
    geometry.generate(path, cache, 7, records.values())
    with closing(sqlite3.connect(cache)) as db:
        identity = dict(db.execute("SELECT key,value FROM metadata"))["identity"]
    return path, identity, tmp_path / "report.json"


def _rows(path):
    with closing(sqlite3.connect(path)) as db:
        return {(ref, stage): payload for ref, stage, payload in db.execute(
            "SELECT ref,stage,payload FROM explorer_projection")}


def test_geometry_scope_preserves_protected_pages_punches_and_parser_proof(snapshot):
    path, identity, report = snapshot
    before = _rows(path)
    result = reconcile_geometry_shadow(path, 7, identity, report)
    after = _rows(path)
    assert result == json.loads(report.read_bytes())
    assert result["changed"] == result["geometry_gaps"] == result["protected_ready"] == 2
    assert result["other"] == 2 and result["events"]["by_block"] == {"lot": 7}
    assert {key for key, raw in before.items() if raw != after[key]} == {("a", "effective"), ("b", "effective")}
    row = json.loads(after["a", "effective"])
    assert row["page_state_reason"] == "geometry_gap" and row["geometry_gap_ids"]
    assert row["state"] == state_aliases(row, "effective")["delivery_state"] == "REVIEW_REQUIRED"
    assert not row["delivery_gap"] and not row["operational_queue_eligible"]
    assert sealed_projection_row(row, "effective") == _row("a")
    repeated = reconcile_geometry_shadow(path, 7, identity, report)
    assert repeated["changed"] == 0 and repeated["reused"] == 2 and _rows(path) == after


def test_unchanged_document_keeps_review_and_resolved_region_releases_it(snapshot, monkeypatch):
    path, identity, report = snapshot
    reconcile_geometry_shadow(path, 7, identity, report)
    old = json.loads(_rows(path)["a", "effective"])
    with closing(sqlite3.connect(path)) as db:
        packed = db.execute("SELECT payload FROM detail_projection WHERE ref='a'").fetchone()[0]
    result = dict(rows=[("lot", "a", "effective", json.dumps(_row("a")), 1, 0, 0, 0)],
                  details=[("lot", "a", packed)])

    def update(changed):
        projected = document_state_rows(result, [], ("k", "v"), 8, previous_rows={"a": old},
                                        changed_details=changed)
        return json.loads(projected["rows"][0][3])

    assert update(set())["geometry_gap_ids"] == old["geometry_gap_ids"]
    assert update({"a"})["page_state_reason"] == "geometry_gap"
    monkeypatch.setattr(geometry, "assess_page", lambda *_: dict(status="HOLD_LAYOUT_IDENTITY"))
    assert update({"a"})["page_state"] == "REVIEW_REQUIRED"
    monkeypatch.setattr(geometry, "assess_page", lambda page, *_: dict(
        status="SHADOW", effective_page_sha256=fingerprint(page), candidates=[]))
    restored = update({"a"})
    assert restored["page_state_reason"] == "published_delivery" and "geometry_gap_ids" not in restored


def test_invalid_scope_and_unbound_evidence_stop_without_mutation(snapshot):
    path, identity, report = snapshot
    before = _rows(path)
    for rev, token in ((8, identity), (7, "wrong")):
        with pytest.raises(ValueError):
            reconcile_geometry_shadow(path, rev, token, report)
    with closing(sqlite3.connect(path)) as db, db:
        blob = db.execute("SELECT payload FROM detail_projection WHERE ref='b'").fetchone()[0]
        page = json.loads(zlib.decompress(blob))
        page["page"]["changed"] = True
        db.execute("UPDATE detail_projection SET payload=? WHERE ref='b'", (zlib.compress(json.dumps(page).encode()),))
    with pytest.raises(ValueError, match="Stale"):
        reconcile_geometry_shadow(path, 7, identity, report)
    assert _rows(path) == before and not report.exists()
    live = path.with_name(".workspace.sqlite")
    path.rename(live)
    with pytest.raises(ValueError, match="shadow"):
        reconcile_geometry_shadow(live, 7, identity, report)


def test_write_failure_rolls_back_first_page_and_logs_wait(snapshot, monkeypatch, caplog):
    from core.pipeline.progress import progress_operation
    from core.workspace import geometry_page_state

    path, identity, report = snapshot
    before = _rows(path)
    with closing(sqlite3.connect(path)) as db:
        db.execute("""CREATE TRIGGER stop_b BEFORE UPDATE ON explorer_projection WHEN NEW.ref='b'
                   BEGIN SELECT RAISE(ABORT, 'injected'); END""")
    original = geometry_page_state._validate_cache

    def pause(*args, **kwargs):
        time.sleep(0.15)
        return original(*args, **kwargs)

    monkeypatch.setattr(geometry_page_state, "_validate_cache", pause)
    monkeypatch.setattr(geometry_page_state, "progress_operation",
                        lambda *a, **k: progress_operation(*a, **k, interval=0.01))
    with caplog.at_level(logging.INFO), pytest.raises(sqlite3.IntegrityError, match="injected"):
        reconcile_geometry_shadow(path, 7, identity, report)
    assert "heartbeat" in caplog.text and "attesa SQLite" in caplog.text and "stato=failed" in caplog.text
    assert _rows(path) == before and not report.exists()


def test_geometry_cli_outputs_and_failure(snapshot):
    path, identity, report = snapshot
    command = [sys.executable, str(Path(__file__).parents[1] / "src/scripts/reconcile_page_state.py"),
               "--shadow", str(path), "--revision", "7", "--report", str(report), "--geometry-identity"]
    for flags in ([], ["--verbose"], ["--json"]):
        run = subprocess.run([*command, identity, *flags], capture_output=True, text=True)
        assert run.returncode == 0, run.stderr
        assert "INFO" in run.stderr and "stato=success" in run.stderr
        if flags == ["--json"]:
            assert json.loads(run.stdout) == json.loads(report.read_bytes())
        else:
            assert len(run.stdout.splitlines()) == 1 and str(report) in run.stdout
    failed = subprocess.run([*command, "stale"], capture_output=True, text=True)
    assert failed.returncode == 1 and not failed.stdout and "stato=failed" in failed.stderr
