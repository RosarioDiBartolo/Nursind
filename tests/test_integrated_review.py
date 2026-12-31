import copy
import json
from pathlib import Path
import sqlite3

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.historical_review_coverage import reconcile_complete_ai_review
from core.workspace.integrated_review import (
    checked_revisions, decision, permits_history, unresolved_conflict,
)
from test_historical_review_coverage import ai_fixture, LOT, REF, REV

KEYS = ("c" * 64, "d" * 64)


def inputs():
    row, detail, sources, _ = ai_fixture()
    detail["page"]["integration_context"]["targets"] = {}
    row.update(review_status="ok", source_sha256="a" * 64, page=1)
    sources[0]["payload"]["pages"][0]["revision"] = "b" * 64
    return row, detail, sources


def check(row, detail, sources, pin, approved=True):
    return reconcile_complete_ai_review(
        LOT, REF, row, detail, sources, KEYS, REV, pin,
        {fingerprint(pin)} if approved else set(), operational=True,
    )


def test_rebind_operational_only():
    row, detail, sources = inputs()
    pin = decision(sources[0], detail, KEYS, REV)
    result = check(row, detail, sources, pin)
    assert result["candidate_basis"] == "integrated_operational_review"
    assert not result["independent_coverage_confirmed"]
    assert not check(row, detail, sources, pin, False)["candidate_basis"]
    changed = copy.deepcopy(detail)
    changed["page"]["quality"] = {"changed": True}
    assert not check(row, changed, sources, pin)["candidate_basis"]


@pytest.mark.parametrize("failure", ["partial", "manual", "missing", "extra", "held", "duplicate"])
def test_decision_cannot_override_failed_checks(failure):
    row, detail, sources = inputs()
    reading = sources[0]["payload"]["pages"][0]
    if failure == "partial":
        reading["status"] = "partial"
    elif failure == "manual":
        row["manual_reviewed"] = True
    elif failure == "missing":
        detail["decisions"].clear()
    elif failure == "extra":
        row["events"] += 1
    elif failure == "duplicate":
        detail["decisions"] *= 2
    else:
        reading["metadata"]["held_occurrences"] = [1]
    pin = decision(sources[0], detail, KEYS, REV)
    assert not check(row, detail, sources, pin)["candidate_basis"]


def test_history_and_conflicts():
    row, detail, sources = inputs()
    pin = decision(sources[0], detail, KEYS, REV)
    assert not permits_history(pin, ("REVIEWED", "a" * 64, 1, []), row)
    gap = dict(gap_id="g", type="unresolved_date", status="OPEN")
    page = {"gaps": [gap]}
    diag = {"g": ("DATE_CONFLICT",)}
    assert unresolved_conflict(page, diag, False)
    assert not unresolved_conflict(page, diag, True)
    gap["status"] = "CONFLICTING"
    assert unresolved_conflict(page, diag, True)


def test_changed_binding_or_journal_digest_fails_closed():
    row, detail, sources = inputs()
    pin = decision(sources[0], detail, KEYS, REV)
    assert not check(row, detail, sources, dict(pin, keys=["x", "y"]))["candidate_basis"]
    assert not check(row, detail, sources, dict(pin, revision=REV+1))["candidate_basis"]


@pytest.fixture
def correction_db():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    try:
        db.executescript((Path(__file__).parents[1] / "src/core/workspace/schema.sql").read_text(encoding="utf-8"))
        yield db
    finally:
        db.close()


def _continuation(db, issue=None):
    from core.integration.workspace_review_receive import before_signature, checked_reading, stage_page
    from core.workspace.projection import POLICY
    from core.workspace.saved_coverage_receipts import _reading_digest
    from core.workspace.store import Workspace

    old, new = "2021-06-02", "2021-06-16"
    if issue == "month":
        new = "2021-07-16"
    if issue == "year":
        new = "2022-06-16"
    record = dict(page_ref=REF, page_no=1, source_digest="a"*64)
    page = dict(page_ref=REF, integration_context=dict(revision="parser", page=record))
    db.execute("INSERT INTO lots VALUES(?,?,?,?)", (LOT, "{}", "{}", POLICY))
    db.execute("INSERT INTO documents VALUES(?,?,?)", (LOT, "doc", "{}"))
    db.execute("INSERT INTO pages VALUES(?,?,'doc',0,1,'test',NULL,?)", (LOT, REF, json.dumps(page)))
    db.execute("INSERT INTO explorer_projection(lot,ref,stage,payload) VALUES(?,?,'effective',?)",
               (LOT, REF, json.dumps(dict(source_sha256=record["source_digest"], page=1))))
    observations, edits, entities = [], [], []
    for i, (direction, clock) in enumerate([("E", "12:04"), ("U", "17:32")]):
        if i == 0 and issue == "midnight":
            clock = "00:00"
        ident = f"synthetic-{i}"
        value = dict(event_ts=old+"T"+clock+":00", event_kind=direction, event_time_hhmm=clock)
        event = dict(id=ident, type="event", page_ref=REF, value=value,
                     provenance=dict(origin="parser"), anchor={})
        if i == 0 and issue == "protected":
            event["attribute_provenance"] = dict(date=dict(origin="manual_integration"))
        if i == 0 and issue == "ai":
            event["provenance"]["origin"] = "ai_integration"
        db.execute("INSERT INTO parsed_entities VALUES(?,?,?,?,?,?,?,?,?)",
                   (LOT, REF, i, ident, "event", old, clock, direction, json.dumps(event)))
        db.execute("INSERT INTO ready_projection VALUES(?,?,?,?)", (LOT, REF, ident, json.dumps(value)))
        entities.append(event)
        obs = dict(type="event", date=new, day=16, time=clock, direction=direction)
        edits.append((ident, old, new, direction, clock))
        if issue == "time":
            obs.update(date=old, day=2, time=clock[:-1]+"1")
            edits[-1] = (ident, clock, obs["time"])
        observations.append(obs)
    if issue == "another_page":
        db.execute("INSERT INTO pages VALUES(?,'other','doc',1,2,'test',NULL,'{}')", (LOT,))
        duplicate = dict(entities[0]["value"], event_ts=new+"T12:04:00")
        db.execute("INSERT INTO ready_projection VALUES(?,'other','x',?)", (LOT, json.dumps(duplicate)))
    if issue == "observed_twice":
        observations.append(observations[0])
    if issue == "old_still_present":
        observations.append(dict(observations[0], date=old, day=2))
    if issue == "missing":
        observations.pop()
    receipt = stage_page(Workspace("unused"), db, LOT, REF, assignment="synthetic", pilot_id="A01",
                         agent="test", expected_revision=0, source_digest=record["source_digest"],
                         page_no=1, before_events_sha256=before_signature(db, LOT, REF),
                         observations=observations, reading_sha256=_reading_digest(observations),
                         whole_page_success=True)
    ident = receipt["source_id"]
    reading = checked_reading(db, LOT, REF, ident)
    page["entities"] = entities
    if issue == "tamper":
        db.execute("UPDATE changes SET detail='{}'")
    if issue == "forged":
        reading["metadata"]["assignment"] = "other"
    if issue == "parsed":
        db.execute("UPDATE parsed_entities SET payload='{}'")
    if issue == "ready":
        db.execute("UPDATE ready_projection SET payload=json_set(payload,'$.flag',1)")
    if issue == "duplicate_id":
        edits.append(edits[0])
    if issue in {"id", "old", "new", "direction", "time_mismatch"}:
        pos = ["id", "old", "new", "direction", "time_mismatch"].index(issue)
        edited = list(edits[0])
        edited[pos] = ["other", "2021-06-03", "2021-06-17", "U", "12:05"][pos]
        edits[0] = tuple(edited)
    return db, LOT, REF, page, reading, ident, [], edits, receipt["revision"]


@pytest.mark.parametrize("issue", [None, "time"])
def test_approved_changes_are_scoped_by_id_and_field(correction_db, issue):
    args = _continuation(correction_db, issue)
    before = correction_db.total_changes
    assert checked_revisions(*args[:7], [], args[-1]) == []
    items = checked_revisions(*args)
    assert correction_db.total_changes == before and len(items) == 2
    for target, edit, item in zip(args[3]["entities"], args[7], items, strict=True):
        assert item["action"] == "UPDATE" and item["target_id"] == target["id"]
        assert item["changes"] == ({"time": edit[2]} if issue else {"date": edit[2]})
        assert item["expected_entity"] == fingerprint(target) and item["review_source_id"] == args[5]


def test_continuation_replay_preserves_punch_ids_and_clocks(correction_db):
    from core.integration.revision_engine import apply_revisions, revision_sources
    from core.integration.revision_values import event_attributes

    args = _continuation(correction_db)
    page = dict(args[3], gaps=[])
    view = page["integration_context"]
    entries = revision_sources({REF: view}, checked_revisions(*args))
    after, applied = apply_revisions(page, entries, [], view)
    assert [r["status"] for r in applied] == ["active", "active"]
    for original, revised in zip(page["entities"], after["entities"], strict=True):
        assert revised["id"] == original["id"]
        assert event_attributes(revised) == dict(event_attributes(original), date="2021-06-16")
        assert revised["value"]["event_ts"][:10] == "2021-06-16"


@pytest.mark.parametrize("issue", [
    "month", "year", "midnight", "protected", "ai", "another_page", "observed_twice", "old_still_present",
    "missing", "tamper", "forged", "parsed", "ready", "duplicate_id", "id", "old", "new", "direction",
    "time_mismatch",
])
def test_date_correction_rejects_unproven_or_stale_target(correction_db, issue):
    args = _continuation(correction_db, issue)
    before = correction_db.total_changes
    with pytest.raises(ValueError):
        checked_revisions(*args)
    assert correction_db.total_changes == before
