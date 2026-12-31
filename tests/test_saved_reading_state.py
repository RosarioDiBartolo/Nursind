"""An explicit decision changes only the status of the bound Effective page."""
import json
import logging
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import POLICY as STATE, stored_page_state
from core.workspace.saved_reading_state import (
    ACTION, POLICY, accepted_row, decision_prefix, page_binding, renew_saved_decision,
)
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


def publish(ws, db, row, result, proof, *, tamper=False, keys=KEYS):
    ws._write_projection(db, LOT, result, keys)
    assert current(db) == row
    decision = dict(schema=POLICY, target="READY", binding=page_binding(db, LOT, row, keys),
                    revision=ws._revision(db)+1, proof=proof)
    ws._record(db, ACTION, LOT, detail=dict(decisions=[fingerprint(decision)]))
    if tamper:
        decision["proof"]["reading"] = "0"*64
    db.execute("INSERT INTO metadata VALUES(?,?)",
               (decision_prefix(LOT, DOC)+fingerprint(REF), dump(decision)))
    ws._write_projection(db, LOT, result, keys)
    return decision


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


def _pilot(ws, db, *, sibling=False, issue=None):
    from core.integration.workspace_review_receive import before_signature, stage_page
    from core.workspace.projection import POLICY as PROJECTION, identities
    from core.workspace.saved_coverage_receipts import _reading_digest

    row, result, proof = fixture(db, status="not_reviewed")
    manifest = dict(document_hashes={DOC: "f"*64})
    db.execute("UPDATE lots SET manifest=?,projection_policy=?", (dump(manifest), PROJECTION))
    keys = identities(manifest["document_hashes"][DOC], [])
    event = dict(event_ts="2020-03-02T00:00:00", event_time_hhmm="24:00", event_kind="U")
    result["ready"] = [(LOT, REF, str(i), dump(event)) for i in range(2)]
    previous = publish(ws, db, row, result, proof, keys=keys)
    ref, number = ("doc#p2", 2) if sibling else (REF, 1)
    record = dict(page_ref=ref, page_no=number, source_digest=row["source_sha256"])
    parsed = dict(page_ref=ref, integration_context=dict(revision="parser", page=record))
    if sibling:
        db.execute("INSERT INTO pages VALUES(?,?,?,1,2,NULL,NULL,?)", (LOT, ref, DOC, dump(parsed)))
        other = dict(row, ref=ref, page=number)
        db.execute("INSERT INTO explorer_projection(lot,ref,stage,payload) VALUES(?,?,'effective',?)",
                   (LOT, ref, dump(other)))
        result["rows"].append((LOT, ref, "effective", dump(other), 0, 0, 0, 0))
    else:
        db.execute("UPDATE pages SET payload=?", (dump(parsed),))
    obs = [dict(type="event", date="2020-03-01", day=1, time="24:00", direction="U") for _ in range(2)]
    if issue == "repeat":
        obs.pop()
    if issue == "direction":
        obs[0]["direction"] = "E"
    if issue == "midnight":
        obs[0].update(date="2020-03-02", day=2, time="00:00")
    if issue == "continuation":
        obs[0].update(date="2020-03-05", day=5, time="18:07")
    receipt = stage_page(ws, db, LOT, ref, assignment="synthetic", pilot_id="A", agent="test",
                         expected_revision=ws._revision(db), source_digest=record["source_digest"],
                         page_no=number, before_events_sha256=before_signature(db, LOT, ref),
                         observations=obs, reading_sha256=_reading_digest(obs),
                         whole_page_success=issue != "partial", limit="crop" if issue == "partial" else None)
    return row, result, keys, previous, receipt["source_id"]


def _renew(ws, db, old, **scope):
    return renew_saved_decision(ws, db, LOT, REF, expected_digest=fingerprint(old),
                                expected_revision=ws._revision(db), **scope)


def test_inactive_renewal_is_explicit_and_idempotent(workspace, caplog):
    with workspace.transaction(write=True) as db, caplog.at_level(logging.INFO):
        row, result, keys, old, ident = _pilot(workspace, db)
        with _renew(workspace, db, old, inactive_source_id=ident) as renewed:
            assert renewed["proof"] == old["proof"]
        log = json.loads(db.execute("SELECT detail FROM changes WHERE revision=?",
                                    (renewed["revision"],)).fetchone()[0])
        assert log["previous"] == old and log["decisions"] == [fingerprint(renewed)]
        accepted = current(db)
        assert accepted["page_state"] == "READY" and accepted["review_status"] == "not_reviewed"
        assert accepted["review_evidence"][0] == {"id": ident, "source": "ai"}
        assert db.execute("SELECT active FROM sources WHERE id=?", (ident,)).fetchone()[0] == 0
        before = db.total_changes
        with _renew(workspace, db, old, inactive_source_id=ident) as replay:
            assert replay == renewed
        assert db.total_changes == before
        regenerated = dict(row, review_evidence=[dict(id=ident, source="ai")])
        result["rows"] = [(LOT, REF, "effective", dump(regenerated), 1, 1, 0, 0)]
        workspace._write_projection(db, LOT, result, keys)
        assert current(db) == accepted
    assert "renewed=1 reused=0" in caplog.text and "renewed=0 reused=1" in caplog.text


@pytest.mark.parametrize("issue", ["repeat", "midnight", "direction", "partial", "active", "manual",
                                   "detail", "event", "journal", "another_source", "tampered", "digest"])
def test_renewal_fails_closed(workspace, issue):
    with workspace.transaction(write=True) as db:
        _, _, _, old, ident = _pilot(workspace, db, issue=issue)
        if issue == "active":
            db.execute("UPDATE sources SET active=1")
        if issue == "manual":
            db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.manual_reviewed',1)")
        if issue == "detail":
            db.execute("UPDATE detail_projection SET payload=?", (b"tamper",))
        if issue == "event":
            db.execute("UPDATE ready_projection SET payload=json_set(payload,'$.extra',1)")
        if issue == "journal":
            db.execute("UPDATE changes SET detail='{}' WHERE action=?", (ACTION,))
        if issue == "another_source":
            workspace._add_source(db, LOT, REF, "ai", "ai", {}, active=False)
        if issue == "tampered":
            db.execute("UPDATE changes SET detail='{}' WHERE action='stage_ai'")
        if issue == "digest":
            old["revision"] = 0
        prior = current(db)
        with pytest.raises(ValueError):
            with _renew(workspace, db, old, inactive_source_id=ident):
                pytest.fail("stale renewal entered the writer")
        assert workspace._revision(db) == 2 and current(db) == prior


@pytest.mark.parametrize("change", ["invalidated", "previous", "ambiguous", "revision"])
def test_renewal_rechecks_scope_and_receipts_after_publication(workspace, change):
    with workspace.transaction(write=True) as db:
        _, _, _, old, ident = _pilot(workspace, db)
        prior = current(db)
        with pytest.raises(ValueError):
            with renew_saved_decision(workspace, db, LOT, REF, expected_digest=fingerprint(old),
                                      expected_revision=1 if change == "revision" else 2,
                                      sibling_source_id=ident if change == "ambiguous" else None,
                                      inactive_source_id=ident):
                assert change in {"invalidated", "previous"}
                if change == "invalidated":
                    db.execute("DELETE FROM changes WHERE action='stage_ai'")
                else:
                    db.execute("UPDATE changes SET detail=json_remove(detail,'$.previous') WHERE revision=3")
        assert workspace._revision(db) == 2 and current(db) == prior
        assert db.execute("SELECT COUNT(*) FROM changes").fetchone()[0] == 2


@pytest.mark.parametrize("issue", [None, "repeat", "midnight", "direction", "partial", "digest",
                                   "status", "page", "document", "manual"])
def test_new_coordinator_proof_requires_complete_exact_reading(workspace, issue):
    with workspace.transaction(write=True) as db:
        row, _, keys, old, ident = _pilot(workspace, db, issue=issue)
        page = json.loads(db.execute("SELECT payload FROM sources WHERE id=?", (ident,)).fetchone()[0])["pages"][0]
        proof = dict(kind="coordinator_stage", source_id=ident, status="ok", reading=fingerprint(page))
        if issue == "digest":
            proof["reading"] = "0"*64
        if issue == "status":
            proof["status"] = "partial"
        if issue == "page":
            row["page"] = 2
        if issue == "document":
            row["source_sha256"] = "f"*64
        if issue == "manual":
            row["manual_reviewed"] = True
        decision = dict(old, proof=proof, binding=page_binding(db, LOT, row, keys))
        accepted = accepted_row(db, LOT, row, keys, decision)
        assert accepted["page_state"] == ("READY" if issue is None else "REVIEW_REQUIRED")


def _addition(ws, db, receipt, n=0, **changes):
    body = dict(operation="ENTITY_REVISION", action="CREATE", source_origin="ai_integration",
                workspace_after_ai=True, page_ref="doc#p2", source_digest="a"*64,
                review_source_id=receipt, revision_id=str(n))
    body.update(changes)
    return ws._add_source(db, LOT, "doc#p2", "history", "ai", body)


@pytest.mark.parametrize("issue", [None, "other_time", "missing", "changed", "month", "unseen", "twice"])
def test_sibling_continuation_needs_the_original_id_and_proof(workspace, monkeypatch, issue):
    from contextlib import nullcontext
    from core.workspace import projection
    from core.workspace.documentary_addition_storage import publish_scoped, snapshot

    with workspace.transaction(write=True) as db:
        _, result, _, old, receipt = _pilot(workspace, db, sibling=True, issue="continuation")
        ref = "doc#p2"
        event = dict(id="original", type="event", page_ref=ref, anchor={}, provenance=dict(origin="parser"),
                     value=dict(event_ts="2020-03-02T18:07:00", event_time_hhmm="18:07", event_kind="U"))
        db.execute("INSERT INTO parsed_entities VALUES(?,?,?,?,?,?,?,?,?)",
                   (LOT, ref, 0, "original", "event", "2020-03-02", "18:07", "U", dump(event)))
        changes = dict(date={"month": "2020-04-05", "unseen": "2020-03-06"}.get(issue, "2020-03-05"))
        if issue == "other_time":
            changes["time"] = "18:08"
        edit = dict(revision="parser", action="UPDATE", changes=changes,
                    expected_entity="0"*64 if issue == "changed" else fingerprint(event),
                    target_id="other" if issue == "missing" else "original")
        ids = (_addition(workspace, db, receipt), _addition(workspace, db, receipt, 1, **edit))
        if issue == "twice":
            ids += (_addition(workspace, db, receipt, 2, **edit),)
        monkeypatch.setattr(projection, "project_document", lambda *a, **kw: dict(result))
        before = current(db)
        with pytest.raises(ValueError) if issue else nullcontext():
            with _renew(workspace, db, old, sibling_source_id=ids) as renewed:
                assert issue is None
                publish_scoped(workspace, db, LOT, dict(documents=[dict(document_id=DOC)], decisions=[]),
                               {ref}, snapshot(db, LOT, DOC))
            before["review_evidence"][-1]["digest"] = fingerprint(renewed)
        assert current(db) == before


@pytest.mark.parametrize("count", [1, 2])
def test_scoped_sibling_renewal_and_refresh(workspace, monkeypatch, count):
    from core.workspace import projection
    from core.workspace.documentary_addition_storage import publish_scoped, snapshot

    with workspace.transaction(write=True) as db:
        row, result, _, old, receipt = _pilot(workspace, db, sibling=True)
        ids = tuple(_addition(workspace, db, receipt, i) for i in range(count))
        scope = dict(sibling_source_id=ids[0] if count == 1 else ids)
        prior = current(db)
        monkeypatch.setattr(projection, "project_document", lambda *a, **kw: dict(result))
        with _renew(workspace, db, old, **scope) as renewed:
            publish_scoped(workspace, db, LOT, dict(documents=[dict(document_id=DOC)], decisions=[]),
                           {"doc#p2"}, snapshot(db, LOT, DOC))
        keys = renewed["binding"]["projection"]
        assert keys != old["binding"]["projection"]
        assert renewed["binding"] == dict(old["binding"], projection=keys)
        prior["review_evidence"][-1]["digest"] = fingerprint(renewed)
        assert current(db) == prior
        workspace._write_projection(db, LOT, result, keys)
        assert current(db) == prior
        with _renew(workspace, db, old, **scope) as replay:
            assert replay == renewed


@pytest.mark.parametrize("change", ["no_publish", "unknown", "omitted", "wrong_action", "no_receipt",
                                    "changed_keys", "event_changed", "raise"])
def test_scoped_renewal_rolls_back_even_when_writer_handles_error(workspace, change):
    with workspace.transaction(write=True) as db:
        _, result, _, old, receipt = _pilot(workspace, db, sibling=True)
        ident = _addition(workspace, db, receipt, action="UPDATE" if change == "wrong_action" else "CREATE")
        if change == "unknown":
            ident = "c"*64
        if change == "omitted":
            _addition(workspace, db, receipt, n=1)
        if change == "no_receipt":
            db.execute("DELETE FROM changes WHERE action='stage_ai'")
        if change == "changed_keys":
            db.execute("UPDATE document_projection SET projection_key='new'")
        before = current(db)
        with pytest.raises(ValueError):
            with _renew(workspace, db, old, sibling_source_id=ident) as renewed:
                assert change in {"no_publish", "event_changed", "raise"}
                if change == "raise":
                    raise ValueError("publication failed")
                if change == "event_changed":
                    result["ready"] = []
                    workspace._write_projection(db, LOT, result, renewed["binding"]["projection"])
        assert workspace._revision(db) == 2 and current(db) == before
        assert db.execute("SELECT COUNT(*) FROM ready_projection").fetchone()[0] == 2
        assert json.loads(db.execute("SELECT value FROM metadata WHERE key=?",
                                     (decision_prefix(LOT, DOC)+fingerprint(REF),)).fetchone()[0]) == old
