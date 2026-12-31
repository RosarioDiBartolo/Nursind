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


@pytest.mark.parametrize("issue", [None, "stale", "manual", "ambiguous", "retained", "observed", "duplicate"])
def test_excess_requires_distinct_confirmed_replacement(issue):
    from collections import Counter
    from core.workspace.integrated_review import _excess_events

    date = "2024-01-06"
    events = [dict(id=clock, type="event", anchor={}, provenance=dict(origin="parser"),
                   value=dict(event_ts=f"{date} {clock}:00", event_kind="E", event_time_hhmm=clock))
              for clock in ["07:00", "07:01"]]
    if issue == "manual":
        events[0]["attribute_provenance"] = dict(time=dict(origin="manual_integration"))
    pin = ("07:00", fingerprint(events[0]), date, "E", "07:00", "07:01")
    if issue == "stale":
        events[0]["value"]["daily_row_id"] = "new"
    existing = Counter((date, "E", e["id"]) for e in events)
    if issue == "ambiguous":
        existing[date, "E", "07:00"] += 1
    observed = Counter({(date, "E", "07:01"): int(issue != "retained")})
    if issue == "observed":
        observed[date, "E", "07:00"] = 1
    pins = [pin] * (2 if issue == "duplicate" else 1)
    result = _excess_events(dict(entities=events), pins, observed, existing)
    if issue is None:
        assert list(result) == [(events[0], {})]
    else:
        with pytest.raises(ValueError):
            list(result)


def test_new_source_identity_preserves_all_predecessor_keys():
    from core.workspace import projection as p
    from core.workspace import documentary_policy_compat as compat

    assert p.LEGACY_COMPATIBLE and p.compatible_projection_policy(compat.V2_POLICY)
    for schema, proof, composition, projection in [
        (None, False, p.LEGACY_COMPOSITION, p.LEGACY_PROJECTION),
        (p.DOCUMENTARY, False, compat.V1_COMPOSITION, compat.V1_PROJECTION),
        (p.SPLIT, False, compat.V2_COMPOSITION, compat.V2_PROJECTION),
        (None, True, compat.V2_COMPOSITION, compat.V2_PROJECTION),
        (p.DOCUMENTARY_DATE, False, p.COMPOSITION_POLICY, p.PROJECTION_POLICY),
    ]:
        sources = [dict(id="a", active=True, payload=dict(schema=schema)),
                   dict(id="b", active=False, payload=dict(schema=p.DOCUMENTARY_DATE))]
        expected = fingerprint([composition, "document", ["a"]])
        assert p.identities("document", sources, proof_packets=proof) == (expected, fingerprint([expected, projection]))


def test_documentary_date_replays_after_the_original_packet_and_preserves_its_evidence():
    from core.workspace.composition import _apply_documentary_date, DOCUMENTARY_DATE
    from core.workspace.documentary_additions import apply_additions
    from core.semantic.models import validate_document
    from core.integration.revision_engine import OPERATION
    from test_documentary_additions import page, payload

    original, packet = page(), payload()
    view = original["integration_context"]
    view["page"]["source_digest"] = packet["source_digest"]
    before = apply_additions(original, [packet])
    target, = before["entities"]
    item = dict(operation=OPERATION, schema=DOCUMENTARY_DATE, documentary_packet=packet["digest"],
                action="UPDATE", review_source_id="a"*64, source_origin="ai_integration", reason="verified",
                changes={"date": "2026-01-03"}, revision_id="c"*64, revision=view["revision"],
                source_digest=packet["source_digest"], page_ref=before["page_ref"],
                target_id=target["id"], expected_entity=fingerprint(target))
    after, applied = _apply_documentary_date(before, item, [packet])
    assert applied["status"] == "active"
    revised, = after["entities"]
    assert revised["id"] == target["id"] and revised["base_value"] == target["value"]
    assert revised["documentary_evidence"] == target["documentary_evidence"] == packet["events"][0]
    assert revised["value"]["event_ts"] == "2026-01-03 08:00:00"
    doc = dict(document_id="doc", pages=[after])
    validate_document(doc)
    for change in (dict(expected_entity="bad"), dict(documentary_packet="bad"),
                   dict(changes={"date": "2026-02-01"}), dict(revision="unexpected")):
        with pytest.raises(ValueError):
            _apply_documentary_date(before, dict(item, **change), [packet])
    for field in ("base_value", "value"):
        invalid = copy.deepcopy(doc)
        invalid["pages"][0]["entities"][0][field]["event_ts"] = "2026-01-04 08:00:00"
        with pytest.raises(ValueError, match="documentary entity binding"):
            validate_document(invalid)
