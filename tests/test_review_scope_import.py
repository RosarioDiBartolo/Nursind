import argparse
import json
import sqlite3
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

import pymupdf
import pytest

from core.integration.review_page_identity import normalized_pdf_digest
from core.integration.review_package import SCHEMA
from core.integration.workspace_review_receive import (
    before_signature, checked_reading, matches_effective, stage_page,
)
from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace import cli
from core.workspace.historical_review_coverage import SCOPE_SCHEMA
from core.workspace.page_state_migration import reconcile_shadow
from core.workspace.projection import POLICY
from core.workspace.saved_coverage_receipts import review_receipts
from core.workspace.store import Workspace
from test_semantic_pipeline import DAY, publish, publish_parsed


@pytest.fixture
def single_review():
    ws = Workspace("unused")
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    schema = Path(__file__).parents[1] / "src/core/workspace/schema.sql"
    db.executescript(schema.read_text(encoding="utf-8"))
    db.execute("INSERT INTO lots VALUES('lot','{}','{}',?)", (POLICY,))
    db.execute("INSERT INTO documents VALUES('lot','doc','{}')")
    digest = "f"*64
    record = dict(page_ref="ref", page_no=2, source_digest=digest)
    parsed = dict(page_ref="ref", integration_context=dict(revision="parser", page=record))
    db.execute("INSERT INTO pages VALUES('lot','ref','doc',1,2,NULL,NULL,?)", (json.dumps(parsed),))
    db.execute("INSERT INTO explorer_projection(lot,ref,stage,payload) VALUES('lot','ref','effective',?)",
               (json.dumps(dict(source_sha256=digest, page=2)),))
    db.commit()
    db.execute("BEGIN IMMEDIATE")
    request = dict(assignment="synthetic", pilot_id="A01", agent="test", expected_revision=0,
                   source_digest=digest, page_no=2, before_events_sha256=sha256(b"[]").hexdigest(),
                   observations=[], reading_sha256=sha256(b"").hexdigest(), whole_page_success=True)
    try:
        yield ws, db, request
    finally:
        db.close()


@pytest.mark.parametrize("number", ["2", 2, "02", "2 ", 2.0, True, "3", None])
def test_original_page_number_requires_exact_decimal_identity(single_review, number):
    ws, db, request = single_review
    raw = json.loads(db.execute("SELECT payload FROM pages").fetchone()[0])
    raw["integration_context"]["page"]["page_no"] = number
    db.execute("UPDATE pages SET payload=?", (json.dumps(raw),))
    if type(number) in (str, int) and str(number) == "2":
        assert stage_page(ws, db, "lot", "ref", **request)["revision"] == 1
    else:
        with pytest.raises(ValueError, match="Origine Parsed"):
            stage_page(ws, db, "lot", "ref", **request)
        assert ws._revision(db) == 0


def test_single_empty_review_is_inactive_idempotent_and_reversible(single_review):
    ws, db, request = single_review
    db.execute("INSERT INTO sources VALUES('old','lot','ref','ai','ai','{}',1)")
    result = stage_page(ws, db, "lot", "ref", **request)
    assert result["revision"] == 1 and not result["duplicate"]
    page = checked_reading(db, "lot", "ref", result["source_id"])
    assert matches_effective(db, "lot", "ref", page)
    assert review_receipts(db, 1) == {("f"*64+"-2", "lot", "ref")}
    assert stage_page(ws, db, "lot", "ref", **request) == {**result, "duplicate": True}
    with pytest.raises(ValueError, match="Conflitto"):
        stage_page(ws, db, "lot", "ref", **dict(request, agent="other"))
    assert dict(db.execute("SELECT id,active FROM sources")) == {"old": 1, result["source_id"]: 0}
    db.rollback()
    assert ws._revision(db) == 0
    assert not db.execute("SELECT * FROM sources").fetchall()
    with pytest.raises(ValueError, match="Transazione"):
        stage_page(ws, db, "lot", "ref", **request)


def test_single_partial_has_no_receipt(single_review):
    ws, db, request = single_review
    request.update(whole_page_success=False, limit="incomplete")
    result = stage_page(ws, db, "lot", "ref", **request)
    assert result["status"] == "partial" and not review_receipts(db, 1)
    assert stage_page(ws, db, "lot", "ref", **request)["duplicate"]
    with pytest.raises(ValueError):
        checked_reading(db, "lot", "ref", result["source_id"])


@pytest.mark.parametrize("change", [
    dict(assignment=" "), dict(pilot_id=""), dict(expected_revision=1), dict(page_no=1),
    dict(source_digest="a"*64), dict(before_events_sha256="b"*64), dict(reading_sha256="c"*64),
    dict(whole_page_success=False), dict(limit="ambiguous"), dict(whole_page_success=1),
    dict(observations=[dict(type="event", date="2020-03-01", day=1, time="14:00", direction=None)]),
])
def test_single_review_rejects_unbound_response(single_review, change):
    ws, db, request = single_review
    with pytest.raises(ValueError):
        stage_page(ws, db, "lot", "ref", **dict(request, **change))
    assert ws._revision(db) == 0
    assert not db.execute("SELECT * FROM sources").fetchall()


def test_single_review_documentary_midnight_and_repeats(single_review):
    ws, db, request = single_review
    observations = [dict(type="event", day=1, date="2020-03-01", direction="U", time="24:00")]*2
    observations.append(dict(type="event", day=2, date="2020-03-02", direction="E", time="00:00"))
    blind = b"2020-03-01 U2400\n2020-03-01 U2400\n2020-03-02 E0000"
    for i, o in enumerate(observations):
        e = dict(event_ts="2020-03-02T00:00:00", event_time_hhmm=o["time"], event_kind=o["direction"])
        db.execute("INSERT INTO ready_projection VALUES('lot','ref',?,?)", (str(i), json.dumps(e)))
    request.update(observations=observations, reading_sha256=sha256(blind).hexdigest(),
                   before_events_sha256=before_signature(db, "lot", "ref"))
    result = stage_page(ws, db, "lot", "ref", **request)
    source_id = result["source_id"]
    page = checked_reading(db, "lot", "ref", source_id)
    assert matches_effective(db, "lot", "ref", page)
    db.execute("UPDATE ready_projection SET payload=json_set(payload,'$.date','2020-03-02') WHERE entity_id='0'")
    assert not matches_effective(db, "lot", "ref", page)
    db.execute("DELETE FROM ready_projection WHERE entity_id='0'")
    assert not matches_effective(db, "lot", "ref", page)
    assert checked_reading(db, "lot", "ref", source_id) == page
    db.execute("UPDATE changes SET detail=json_set(detail,'$.review_scope.reading_sha','invalid')")
    with pytest.raises(ValueError):
        checked_reading(db, "lot", "ref", source_id)


def test_single_review_progress_and_failure(single_review, monkeypatch, caplog):
    import time
    from core.integration import workspace_review_receive as receiver
    from core.pipeline.progress import progress_operation

    ws, db, request = single_review
    caplog.set_level("INFO", logger="core.pipeline.progress")
    monkeypatch.setattr(receiver, "progress_operation",
                        lambda stage, **kw: progress_operation(stage, interval=0.01, **kw))
    original = ws._require_projection

    def wait_for_projection(db, lot):
        time.sleep(0.08)
        original(db, lot)

    monkeypatch.setattr(ws, "_require_projection", wait_for_projection)
    with pytest.raises(ValueError, match="Impronta"):
        stage_page(ws, db, "lot", "ref", **dict(request, before_events_sha256="b"*64))
    assert "heartbeat" in caplog.text and "stato=failed" in caplog.text
    stage_page(ws, db, "lot", "ref", **dict(request, whole_page_success=False, limit="incomplete"))
    assert "stato=partial" in caplog.text and "pending_commit" in caplog.text


def test_import_approved_review(tmp_path, capsys, monkeypatch):
    root = tmp_path / "artifacts"
    lot = "Blocco 1/Fixture/artifacts"
    with pymupdf.open() as document:
        document.new_page().insert_text((20, 30), "12 E07:30 U14:00")
        pdf = document.tobytes()
    sha = sha256(pdf).hexdigest()
    publish(root, resolved=False, source_digest=sha)
    publish_parsed(root)
    ws = Workspace(tmp_path / "fixture-shadow.sqlite")
    ws.initialize()
    ws.import_lot(lot, root)
    rev = ws.pages(lot)["revision"]
    ledger = dict(schema="nursind.delivery_review_history_scope.v1", revision=rev, records=[])
    reconcile_shadow(ws.path, rev, ledger, tmp_path / "migration.json")
    ref = ws.pages(lot)["rows"][0]["ref"]
    assert ws.pages(lot)["summary"]["delivery_review_pages"] == 1
    version = ws.page(lot, ref)["parsed"]["integration_context"]["revision"]
    key = dict(page_ref=ref, source_digest=sha, revision=version)
    assignment = dict(**key, original_page=1, lot=lot)
    pages = [dict(**assignment, assignments=[assignment], pdf="pages/test.pdf",
                  exported_pdf_sha256=sha, normalized_pdf_sha256=normalized_pdf_digest(pdf))]
    manifest = dict(schema=SCHEMA, run=str(tmp_path), pages=pages,
                    package_id=fingerprint([str(tmp_path), pages]))
    package = tmp_path / "package.zip"
    with ZipFile(package, "w") as archive:
        archive.writestr("pages/test.pdf", pdf)
        archive.writestr("manifest.json", json.dumps(manifest))
    obs = [dict(type="event", date=DAY, day=12, time=t, direction=d)
           for t,d in [("07:30","E"), ("14:00","U")]]
    reading = dict(**key, status="ok", observations=obs,
                   metadata=dict(notebook_page=dict(status="ok"), original_events=obs,
                                 document_classification=dict(page_type="attendance"), adapter_errors=[]))
    response = tmp_path / "response.json"
    response.write_text(json.dumps(dict(schema="nursind.observations.v2", pages=[reading],
                                       source=dict(type="ai", model="fixture", run_id="batch"))))
    receipt = dict(schema=SCOPE_SCHEMA, scope="whole_source_page", contract="period-position-v1",
                   source_digest=sha, page_no=1, page_ref=ref, review_revision=version,
                   run_id="batch", reading_sha=fingerprint(reading), response_complete=True,
                   readability_complete=True, assignment_artifact_sha256=file_digest(package),
                   response_artifact_sha256=file_digest(response))
    proof = tmp_path / "receipt.json"
    proof.write_text(json.dumps(receipt))
    parser = cli.configure(argparse.ArgumentParser())
    argv = ["integrate",lot,str(response),"--db",str(ws.path),"--run",str(tmp_path),
            "--package",str(package),"--assignment",lot,"--approved-review-scope",str(proof)]
    with pytest.raises(ValueError, match="Unbound"):
        cli.run(parser.parse_args(argv+["0"*64]))
    with monkeypatch.context() as patch:
        import time
        from core.workspace import review_scope_import
        from core.pipeline.progress import progress_operation

        patch.setattr(review_scope_import, "progress_operation",
                      lambda stage: progress_operation(stage, interval=0.01))
        def delayed_failure(*args, **kwargs):
            time.sleep(0.08)
            raise ValueError("fixture failure")
        patch.setattr(review_scope_import, "route_review", delayed_failure)
        with pytest.raises(ValueError, match="fixture failure"):
            cli.run(parser.parse_args(argv+[fingerprint(receipt)]))
        log = capsys.readouterr().err
        assert "heartbeat" in log and "stato=failed" in log
    assert ws.pages(lot)["revision"] == rev
    with monkeypatch.context() as patch:
        def fail(*args, **kwargs):
            raise RuntimeError("after projection")
        patch.setattr(Workspace, "_record", fail)
        with pytest.raises(RuntimeError, match="after projection"):
            cli.run(parser.parse_args(argv+[fingerprint(receipt)]))
    with ws.transaction() as db:
        assert not db.execute("SELECT 1 FROM metadata WHERE key LIKE ?", (SCOPE_SCHEMA+"%",)).fetchone()
        assert not db.execute("SELECT 1 FROM sources WHERE kind='ai'").fetchone()
    capsys.readouterr()
    for mode in ([], ["--verbose"], ["--json"]):
        assert cli.run(parser.parse_args(argv+[fingerprint(receipt)]+mode)) == 0
        out = capsys.readouterr().out
        if mode == ["--json"]:
            assert len(json.loads(out)["sources"]) == 1
        else:
            assert "fonti associate 1" in out
        row = ws.pages(lot)["rows"][0]
        assert row["page_state_reason"] == "AI_reviewed_success"
        assert ws.pages(lot)["summary"]["ready_events"] == 2
        assert ws.pages(lot)["summary"]["delivery_ready_pages"] == 1
    source, = json.loads(out)["sources"]
    ws.set_active(lot, source, False)
    assert ws.pages(lot)["summary"]["delivery_review_pages"] == 1
    ws.set_active(lot, source, True)
    assert ws.pages(lot)["summary"]["delivery_ready_pages"] == 1
    assert ws.pages(lot)["summary"]["ready_events"] == 2


@pytest.fixture
def coordinated(single_review, monkeypatch):
    from contextlib import contextmanager
    from core.workspace.canonical_page_state import POLICY as state_policy
    from core.workspace.review_scope_import import process_review_page

    ws, db, request = single_review
    db.execute("CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons)")
    row = dict(source_sha256=request["source_digest"], page=2, ref="ref", page_state_policy=state_policy,
               page_state_stage="effective", page_state="READY", page_state_reason="no_operational_gap",
               diagnostic_only=False, operational_queue_eligible=False, coverage_basis="independent_whole_page")
    db.execute("UPDATE explorer_projection SET payload=?", (json.dumps(row),))

    @contextmanager
    def transaction(**kwargs):
        assert kwargs["write"] and kwargs["interactive"]
        db.execute("SAVEPOINT test_writer")
        try:
            yield db
        except BaseException:
            db.execute("ROLLBACK TO test_writer")
            raise
        finally:
            db.execute("RELEASE test_writer")

    monkeypatch.setattr(ws, "transaction", transaction)
    return db, request, lambda **kw: process_review_page(ws, "lot", "ref", **kw)


def test_coordinator_preview_commit_and_retry(coordinated):
    db, request, run = coordinated
    preview = run(stage=request, expected=0)
    assert preview["exact"] and preview["simulated"] and preview["revision"] == 1
    assert not db.execute("SELECT id FROM sources").fetchall()
    result = run(stage=request, expected=0, simulate=False)
    assert result["source_id"] == preview["source_id"]
    assert run(stage=request, expected=1, simulate=False) == result
    assert run(source_id=result["source_id"], expected=1, simulate=False) == result
    with pytest.raises(ValueError, match="Already reconciled"):
        run(source_id=result["source_id"], expected=1, additions=[(DAY, "E", "08:00")], simulate=False)
    assert db.execute("SELECT COUNT(*) FROM changes").fetchone()[0] == 1


@pytest.mark.parametrize("reason", ["aliases", "history", "partial", "revision", "decision", "flag"])
def test_coordinator_fails_closed_before_commit(coordinated, reason):
    db, request, run = coordinated
    options = dict(expected=0, simulate=False)
    if reason == "aliases":
        db.execute("INSERT INTO pages VALUES('lot','alias','doc',2,2,NULL,NULL,'{}')")
        db.execute("INSERT INTO explorer_projection(lot,ref,stage,payload) "
                   "SELECT lot,'alias',stage,payload FROM explorer_projection WHERE ref='ref'")
    elif reason == "history":
        db.execute("INSERT INTO canonical_review_history VALUES('lot','ref','HOLD_UNKNOWN','digest',2,'[]')")
    elif reason == "partial":
        request.update(whole_page_success=False, limit="unreadable")
        options.update(decide=True)
    elif reason == "revision":
        options.update(expected=1)
    elif reason == "decision":
        options.update(decisions={"ref": "b"*64})
    else:
        options.update(simulate=None)
    with pytest.raises(ValueError):
        run(stage=request, **options)
    assert not db.execute("SELECT id FROM sources").fetchall()
    assert not db.execute("SELECT revision FROM changes").fetchall()


def test_coordinator_records_partial_without_promoting_it(coordinated):
    db, request, run = coordinated
    request.update(whole_page_success=False, limit="unreadable")
    response = run(stage=request, expected=0, simulate=False)
    assert response["status"] == "partial" and not response["exact"]
    assert not review_receipts(db, 1)


@pytest.mark.parametrize("cause", ["repeated", "unseen", "existing", "midnight", "stale"])
def test_approved_delta_rejects_non_unique_event(single_review, cause):
    from core.workspace.integrated_review import checked_revisions
    _, db, request = single_review
    db.execute("UPDATE pages SET employee='emp'")
    digest = request["source_digest"]
    page = dict(integration_context=dict(revision="parser", page=dict(source_digest=digest)))
    obs = dict(date=DAY, direction="E", time="07:00")
    reading = dict(page_ref="ref", source_digest=digest, revision="parser", observations=[obs])
    args = [(DAY, "E", "07:00")]
    if cause == "repeated":
        args += args
    if cause == "unseen":
        obs.update(time="07:01")
    if cause == "existing":
        payload = dict(event_ts=DAY+" 07:00:00", event_time_hhmm="07:00", event_kind="E")
        db.execute("INSERT INTO ready_projection VALUES('lot','ref','event',?)", (json.dumps(payload),))
    if cause == "midnight":
        args = [(DAY, "E", "00:00")]
        obs.update(time="00:00")
    if cause == "stale":
        reading.update(revision="changed")
    with pytest.raises(ValueError):
        checked_revisions(db, "lot", "ref", page, reading, "c"*64, args, [], 0)


@pytest.mark.parametrize("issue", [None, "alias", "repeat", "no_pin", "period", "forged", "duplicate_pin"])
def test_midnight_requires_pinned_occurrence_and_free_direction(single_review, issue):
    from core.workspace.integrated_review import checked_revisions
    from core.workspace.saved_coverage_receipts import _reading_digest

    ws, db, request = single_review
    db.execute("UPDATE pages SET employee='emp'")
    db.execute("INSERT INTO pages VALUES('lot','next','doc',2,3,'emp',NULL,'{}')")
    event = dict(event_ts="2024-01-01 00:00:00", event_time_hhmm="00:00",
                 event_kind="U" if issue == "alias" else "E")
    db.execute("INSERT INTO ready_projection VALUES('lot','next','previous',?)", (json.dumps(event),))
    obs = [dict(type="event", date="2023-12-31", day=31, direction="U", time="24:00")]
    if issue == "repeat":
        obs *= 2
    request.update(observations=obs, reading_sha256=_reading_digest(obs))
    sid = stage_page(ws, db, "lot", "ref", **request)["source_id"]
    reading = checked_reading(db, "lot", "ref", sid)
    if issue == "forged":
        reading["metadata"]["assignment"] = "other"
    page = dict(integration_context=dict(revision="parser", period="2024-01" if issue == "period" else "2023-12",
                                        page=dict(source_digest=request["source_digest"])))
    args = [("2023-12-31", "U", "24:00")]
    pins = [] if issue == "no_pin" else args * (2 if issue == "duplicate_pin" else 1)

    def run():
        return checked_revisions(db, "lot", "ref", page, reading, sid, args, [], 1, boundaries=pins)

    if issue is None:
        item, = run()
        assert item["changes"] == dict(date="2023-12-31", direction="U", time="24:00")
    else:
        with pytest.raises(ValueError):
            run()


def test_exclusions_cannot_be_applied_to_an_unprotected_page(coordinated):
    db, request, run = coordinated
    with pytest.raises(ValueError, match="Pin and renew"):
        run(stage=request, expected=0, exclusions=[("stale",)], decide=True, simulate=False)
    assert not db.execute("SELECT id FROM sources").fetchall()
