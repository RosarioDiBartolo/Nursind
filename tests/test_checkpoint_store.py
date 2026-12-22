"""S1: indexed resume, lot ownership, receipts, and caller transactions."""
import logging
import sqlite3
import time

import pytest

from core.pipeline.checkpoint_plan import WorkKey, WorkUnit, configuration_id
from core.pipeline.checkpoint_store import PENDING_SQL, checkpoint_coordinator, checkpoint_status
from core.pipeline import checkpoint_store


def unit(number, step="extract", *, source="pdf", deps=(), max_failures=3, config="same"):
    return WorkUnit(WorkKey(step, str(number)), source, "v1", config, deps, max_failures)


def test_indexed_resume_does_not_open_12000_completed_outputs(tmp_path, monkeypatch):
    database = tmp_path / "workspace.sqlite"
    output = tmp_path / "reading.json"
    output.write_text("verified")
    total = 12000
    with checkpoint_coordinator(database, "block/lot") as store:
        store.register_plan([unit(i) for i in range(total + 3)])
        # A realistic sealed ledger without 12,000 SQLite write transactions.
        with store.transaction() as db:
            from core.pipeline.fingerprints import file_digest
            import json
            receipt = json.dumps({"result": {}, "artifacts": [
                {"artifact": str(output), "sha256": file_digest(output)}]})
            db.execute("UPDATE checkpoint_units SET state='completed',result=? "
                       "WHERE CAST(unit AS INTEGER)<?", (receipt, total))
    accesses = []
    real_digest = checkpoint_store.file_digest
    monkeypatch.setattr(checkpoint_store, "file_digest", lambda path: accesses.append(path) or real_digest(path))
    import core.pipeline.task_store as legacy
    monkeypatch.setattr(legacy, "file_digest", lambda path: accesses.append(path) or real_digest(path))
    with checkpoint_coordinator(database, "block/lot") as store:
        with store.transaction() as db:
            plan = db.execute("EXPLAIN QUERY PLAN " + PENDING_SQL, ("block/lot", "extract", "[]", 20)).fetchall()
            assert any("SEARCH u USING INDEX checkpoint_pending" in row[3] for row in plan), plan
        claims = store.claim("extract", 20)
        assert {c.key.unit for c in claims} == {"12000", "12001", "12002"}
        assert accesses == []
        assert checkpoint_status(database, "block/lot")["steps"]["extract"]["completed"] == total
        assert accesses == []
        output.unlink()
        assert store.verify("extract") == {"verified": total, "invalid": total, "affected": total}
        assert len(accesses) == total


def test_lot_lease_crash_retry_exhaustion_and_no_recovery_of_other_lot(tmp_path):
    db = tmp_path / "workspace.sqlite"
    with checkpoint_coordinator(db, "A") as a:
        a.register_plan([unit(1, max_failures=2), unit(2, "parse", deps=(unit(1).key,))])
        first = a.claim("extract")[0]
        with checkpoint_coordinator(db, "B") as b:
            b.register_plan([unit(1)])
            other = b.claim("extract")[0]
            with pytest.raises(RuntimeError, match="Another extraction"):
                with checkpoint_coordinator(db, "A"):
                    pass
            assert checkpoint_status(db, "A")["steps"]["extract"] == {"running": 1}
        # B's coordinator ended without confirming its claim (crash analogue).
        assert checkpoint_status(db, "B")["steps"]["extract"] == {"running": 1}
    with checkpoint_coordinator(db, "A") as a:
        assert checkpoint_status(db, "B")["steps"]["extract"] == {"running": 1}
        assert checkpoint_status(db, "A")["steps"]["extract"] == {"interrupted": 1}
        second = a.claim("extract")[0]
        assert second.attempt == first.attempt + 1
        with pytest.raises(ValueError, match="Stale"):
            a.confirm(first, {})
        a.fail(second, "transient")
        third = a.claim("extract")[0]
        a.fail(third, "transient")
        assert a.claim("extract") == []
        assert a.claim("parse") == []
        assert checkpoint_status(db, "A")["steps"]["extract"] == {"failed": 1}
    with checkpoint_coordinator(db, "B") as b:
        assert b.claim("extract")[0].attempt == other.attempt + 1


def test_plan_identity_dependencies_worker_settings_and_repeat(tmp_path):
    db = tmp_path / "workspace.sqlite"
    settings = {"engine_contract": "v1", "workers": 2}
    config = configuration_id(settings, relevant=["engine_contract"])
    extract = unit(1, config=config)
    parse = unit(1, "parse", deps=(extract.key,))
    independent = unit(2)
    with checkpoint_coordinator(db, "A") as a:
        a.register_plan([extract, parse, independent])
        for claim in a.claim("extract", 10):
            a.confirm(claim, {})
        a.confirm(a.claim("parse")[0], {})
        before = checkpoint_status(db, "A")
        settings["workers"] = 20
        assert configuration_id(settings, relevant=["engine_contract"]) == config
        assert a.register_plan([extract, parse, independent])["changed"] == 0
        assert checkpoint_status(db, "A") == before
        assert a.claim("extract") == []
        # Change only the source dependency; unrelated completed unit stays sealed.
        a.register_plan([unit(1, source="changed", config=config)])
        assert {c.key for c in a.claim("extract", 10)} == {extract.key}
        assert a.claim("parse") == []
        assert not checkpoint_status(db, "A")["complete"]
        with pytest.raises(ValueError, match="Cyclic"):
            a.register_plan([unit(1, source="changed", config=config, deps=(parse.key,))])
        assert a.claim("parse") == []


def test_workspace_transaction_rollback_and_repeatable_schema(tmp_path):
    from core.workspace.store import Workspace
    ws = Workspace(tmp_path / "workspace.sqlite")
    # Simulate the old Workspace, initialized before checkpoint migration.
    with sqlite3.connect(ws.path) as db:
        db.executescript("CREATE TABLE metadata(key TEXT PRIMARY KEY,value INTEGER NOT NULL);"
                         "INSERT INTO metadata VALUES('schema',1),('revision',7);"
                         "CREATE TABLE example(id INTEGER PRIMARY KEY);")
    ws.initialize()
    ws.initialize()
    with ws.checkpoints("A") as store:
        store.register_plan([unit(1)])
        claim = store.claim("extract")[0]
        with pytest.raises(RuntimeError, match="rollback"):
            with ws.transaction(write=True) as db:
                db.execute("INSERT INTO example VALUES(1)")
                store.confirm(claim, {"id": 1}, db=db)
                raise RuntimeError("rollback")
        assert ws.checkpoint_status("A")["steps"]["extract"] == {"running": 1}
        with ws.transaction(write=True) as db:
            assert db.execute("SELECT count(*) FROM example").fetchone()[0] == 0
            assert ws._revision(db) == 7
            db.execute("INSERT INTO example VALUES(1)")
            store.confirm(claim, {"id": 1}, db=db)
        assert ws.checkpoint_status("A")["complete"]
        assert store.verify("extract", validate_result=lambda db, key, result:
                            db.execute("SELECT 1 FROM example WHERE id=?", (result["id"],)).fetchone())["invalid"] == 0


def test_external_receipt_crash_adoption_and_partial_progress(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    db = tmp_path / "workspace.sqlite"
    output = tmp_path / "result"
    with checkpoint_coordinator(db, "A", interval=.02) as store:
        store.register_plan([unit(1), unit(2)])
        store.claim("extract")
        output.write_text("source-bound valid result")
        time.sleep(.07)
    with checkpoint_coordinator(db, "A") as store:
        claim, failed = store.claim("extract", 2)
        # The consumer verifies identity/format, then adopts the already published file.
        assert output.read_text() == "source-bound valid result"
        store.confirm(claim, {}, artifacts=[output])
        store.fail(failed, "invalid_source", retryable=False)
    assert "heartbeat" in caplog.text and "awaiting result" in caplog.text
    assert "stato=partial" in caplog.text and "'failed': 1" in caplog.text
    assert checkpoint_status(db, "A")["steps"]["extract"] == {"completed": 1, "failed": 1}


def test_checkpoint_status_cli_default_verbose_and_json(tmp_path, capsys):
    import json
    from core.workspace.cli import main
    db = tmp_path / "workspace.sqlite"
    with checkpoint_coordinator(db, "A") as store:
        store.register_plan([unit(1), unit(2, "parse")])
        store.confirm(store.claim("extract")[0], {})
    args = ["checkpoint-status", "A", "--db", str(db)]
    assert main(args) == 0
    normal = capsys.readouterr().out
    assert "extract: completed=1" in normal and "parse: pending=1" in normal
    assert main([*args, "--verbose"]) == 0
    assert capsys.readouterr().out == normal
    assert main([*args, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == checkpoint_status(db, "A")


def test_verify_invalidates_only_missing_branch_and_refresh_retires_removed_units(tmp_path):
    db = tmp_path / "workspace.sqlite"
    outputs = [tmp_path / f"result-{i}" for i in (1, 2)]
    with checkpoint_coordinator(db, "A") as store:
        parents = [unit(i) for i in (1, 2)]
        children = [unit(i, "parse", deps=(parent.key,)) for i, parent in enumerate(parents, 1)]
        store.register_plan(parents + children)
        for claim, path in zip(store.claim("extract", 2), outputs):
            path.write_text(claim.key.unit)
            store.confirm(claim, {}, artifacts=[path])
        for claim in store.claim("parse", 2):
            store.confirm(claim, {})
        outputs[0].unlink()
        assert store.verify("extract") == {"verified": 2, "invalid": 1, "affected": 2}
        assert checkpoint_status(db, "A")["steps"] == {
            "extract": {"completed": 1, "pending": 1},
            "parse": {"completed": 1, "pending": 1},
        }
        assert store.register_plan([parents[1]], replace_step="extract")["retired"] == 1
        assert store.register_plan([parents[1]], replace_step="extract")["retired"] == 0
        assert store.claim("parse", 2) == []
        assert store.register_plan([children[1]], replace_step="parse")["retired"] == 1
        assert checkpoint_status(db, "A")["complete"]
