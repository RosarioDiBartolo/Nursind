"""An explicit decision changes only the status of the bound Effective page."""
import json
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import POLICY as STATE, stored_page_state
from core.workspace.saved_reading_state import ACTION, POLICY, decision_prefix, page_binding
from core.workspace.store import Workspace, dump

LOT, DOC, REF = "lot", "doc", "doc#p1"
KEYS = ("c" * 64, "d" * 64)


def fixture(db, status="partial", **overrides):
    db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (STATE,))
    db.execute("CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons)")
    db.execute("INSERT INTO lots VALUES(?,?,?,?)", (LOT, "{}", "tmp", "v"))
    db.execute("INSERT INTO documents VALUES(?,?,?)", (LOT, DOC, "{}"))
    db.execute("INSERT INTO pages VALUES(?,?,?,0,1,NULL,NULL,'{}')", (LOT, REF, DOC))
    reading = dict(status=status, source_digest="a"*64, page_ref=REF, observations=[dict(type="period")])
    source = dict(schema="nursind.observations.v2", pages=[reading], source=dict(run_id="r"))
    if status != "not_reviewed":
        sid = fingerprint([LOT, REF, "ai", source])
        db.execute("INSERT INTO sources VALUES(?,?,?,?,?,?,1)", (sid, LOT, REF, "ai", "ai", dump(source)))
    review = dict(status=status, source=source["source"], observations=reading["observations"])
    blob = zlib.compress(dump(dict(page=dict(ai_review=review))).encode())
    row = dict(ref=REF, key=DOC, page=1, source_sha256="a"*64, page_kind="events_table",
               state="REVIEW_REQUIRED", page_state="REVIEW_REQUIRED", page_state_stage="effective",
               page_state_policy=STATE, page_state_reason="operational_gap", coverage_basis="unknown",
               legacy_functional_state="REVIEW_REQUIRED", operational_queue_eligible=False,
               coverage_reason="printed_clock_mismatch", independent_coverage_confirmed=False,
               review_status=status, diagnostic_only=True, review_evidence=[], review_history_present=True,
               delivery_counts={"review_pending": 1}, gap_evidence=[dict(id="g", disposition="operational")])
    row.update(overrides)
    result = dict(document=DOC, rows=[(LOT, REF, "effective", dump(row), 1, 1, 0, 0)],
                  ready=[(LOT, REF, "event", "{}")], details=[(LOT, REF, blob)])
    proof = dict(kind="active", reading=fingerprint(reading), status=status)
    if status == "not_reviewed":
        proof.update(kind="archive", status="partial", receipt="1"*64, artifact="2"*64)
    return row, result, proof


def current(db):
    return json.loads(db.execute("SELECT payload FROM explorer_projection").fetchone()[0])


def publish(ws, db, row, result, proof, *, tamper=False):
    ws._write_projection(db, LOT, result, KEYS)
    assert current(db) == row
    decision = dict(schema=POLICY, target="READY", binding=page_binding(db, LOT, row, KEYS),
                    revision=ws._revision(db)+1, proof=proof)
    ws._record(db, ACTION, LOT, detail=dict(decisions=[fingerprint(decision)]))
    if tamper:
        decision["proof"]["reading"] = "0"*64
    db.execute("INSERT INTO metadata VALUES(?,?)",
               (decision_prefix(LOT, DOC)+fingerprint(REF), dump(decision)))
    ws._write_projection(db, LOT, result, KEYS)


@pytest.fixture
def workspace(tmp_path):
    ws = Workspace(tmp_path / "test.sqlite")
    ws.initialize()
    return ws


@pytest.mark.parametrize("status", ["ok", "partial", "not_reviewed"])
def test_acceptance_preserves_reading_and_conflict_on_refresh(workspace, status):
    with workspace.transaction(write=True) as db:
        row, result, proof = fixture(db, status)
        publish(workspace, db, row, result, proof)
        accepted = current(db)
        assert stored_page_state(accepted, "effective") == "READY"
        assert accepted["review_status"] == status
        assert accepted["coverage_basis"] == "user_attested"
        assert not accepted["independent_coverage_confirmed"]
        assert accepted["review_evidence"][-1]["source"] == ACTION
        assert accepted["gap_evidence"] == [dict(id="g", disposition="diagnostic")]
        assert accepted["coverage_reason"] == "printed_clock_mismatch"
        assert accepted["delivery_counts"] == row["delivery_counts"]
        assert accepted["diagnostic_only"] and not accepted["operational_queue_eligible"]
        workspace._write_projection(db, LOT, result, KEYS)
        assert current(db) == accepted
        assert db.execute("SELECT payload FROM ready_projection").fetchone()[0] == "{}"
        assert db.execute("SELECT payload FROM detail_projection").fetchone()[0] == result["details"][0][-1]


@pytest.mark.parametrize("change", ["source", "detail", "ready", "row", "keys"])
def test_changed_binding_never_reuses_decision(workspace, change):
    with workspace.transaction(write=True) as db:
        row, result, proof = fixture(db)
        publish(workspace, db, row, result, proof)
        keys = KEYS
        if change == "source":
            db.execute("UPDATE sources SET active=0")
        elif change == "ready":
            result["ready"] = []
        elif change == "detail":
            result["details"] = [(LOT, REF, zlib.compress(b'{"changed":true}'))]
        elif change == "row":
            result["rows"] = [(LOT, REF, "effective", dump(dict(row, manual_reviewed=True)), 1, 1, 0, 0)]
        else:
            keys = ("e"*64, KEYS[1])
        workspace._write_projection(db, LOT, result, keys)
        assert current(db)["page_state"] == "REVIEW_REQUIRED"


@pytest.mark.parametrize("override", [
    {"manual_reviewed": True}, {"manual_classification": {"status": "active"}},
    {"projection_technical_failure": "source_mismatch"}, {"new_operational_gap_ids": ["new"]},
    {"delivery_counts": {"critical": 1}}, {"geometry_gap_ids": ["geom"]},
    {"state": "CLOSED_WITH_LIMITATIONS", "page_state": "CLOSED_WITH_LIMITATIONS",
     "page_state_reason": "accepted_limitation"},
])
def test_decision_cannot_override_existing_guard(workspace, override):
    with workspace.transaction(write=True) as db:
        row, result, proof = fixture(db, **override)
        publish(workspace, db, row, result, proof)
        assert current(db) == row


def test_changed_receipt_aborts_entire_transaction(workspace):
    with pytest.raises(ValueError, match="unbound_saved_reading"):
        with workspace.transaction(write=True) as db:
            row, result, proof = fixture(db)
            publish(workspace, db, row, result, proof, tamper=True)
    with workspace.transaction() as db:
        assert workspace._revision(db) == 0
        assert not db.execute("SELECT 1 FROM explorer_projection").fetchone()


@pytest.mark.parametrize("change", ["keys", "ready", "row", "source", "detail"])
def test_scoped_writer_cannot_reuse_stale_materialized_row(workspace, change):
    with workspace.transaction(write=True) as db:
        row, result, proof = fixture(db)
        publish(workspace, db, row, result, proof)
        accepted = current(db)
        result["rows"] = [tuple(db.execute("SELECT * FROM explorer_projection").fetchone())]
        before = db.total_changes
        workspace._write_projection(db, LOT, result, KEYS)
        assert db.total_changes == before
    with pytest.raises(ValueError, match="stale_saved_reading_projection"):
        with workspace.transaction(write=True) as db:
            keys = KEYS
            if change == "keys":
                keys = (KEYS[0], "e"*64)
            elif change == "row":
                result["rows"] = [(LOT, REF, "effective", dump(dict(accepted, manual_reviewed=True)), 1, 1, 0, 0)]
            elif change == "source":
                db.execute("UPDATE sources SET active=0")
            elif change == "detail":
                result["details"] = [(LOT, REF, zlib.compress(b'{"changed":true}'))]
            else:
                result["ready"] = []
            workspace._write_projection(db, LOT, result, keys)
    with workspace.transaction() as db:
        assert current(db) == accepted
        assert db.execute("SELECT 1 FROM ready_projection").fetchone()
        assert db.execute("SELECT active FROM sources").fetchone()[0] == 1
