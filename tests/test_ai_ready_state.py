import json
import sqlite3
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import stored_page_state
from core.workspace.canonical_projection_materializer import document_state_rows
from core.workspace.page_state_storage import approved_review_scope, bind_review_scope
from test_historical_review_coverage import ai_fixture, LOT, REF, REV


def project(case="success"):
    row, detail, sources, proof = ai_fixture()
    detail["page"]["integration_context"]["targets"] = {}
    detail["coverage"]["unrecovered"] = []
    detail["coverage"]["not_recovered_reasons"] = {}
    detail["page"]["gaps"] = [dict(gap_id="g", type="missing_daily_row",
                                   reason="missing_daily_row", status="OPEN")]
    row.update(ref=REF, page=1, source_sha256="a"*64, review_status="ok",
               delivery_gap=True, delivery_counts={"review_pending": 1})
    proof["readability_complete"] = True
    reading = sources[0]["payload"]["pages"][0]
    if case in ("partial", "failed", "quarantine", "suspended"):
        reading["status"] = case
    if case == "obsolete":
        reading["revision"] = "0"*64
    if case == "conflict":
        detail["coverage"]["not_recovered"] = 1
    if case == "conflicting_gap":
        detail["page"]["gaps"][0]["status"] = "CONFLICTING"
    if case == "diagnostic":
        proof["diagnostic_only"] = True
    if case == "manual":
        row["manual_reviewed"] = True
    if case == "excluded":
        row.update(state="EXCLUDED", delivery_gap=False, delivery_counts={})
    if case == "limited":
        row.update(state="CLOSED_WITH_LIMITATIONS", delivery_gap=False, delivery_counts={})
    if case == "wrong_page":
        proof["page_no"] = 2
    if case == "incomplete":
        proof["response_complete"] = False
    if case == "inactive":
        sources[0]["active"] = 0
    proof["reading_sha"] = fingerprint(reading)
    history = {REF: [{"id": "s", "source": "ai"}]}
    if case == "unknown":
        history[None] = [{"source": "detached"}]
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE metadata(key PRIMARY KEY,value)")
    with pytest.raises(ValueError, match="unapproved"):
        bind_review_scope(db, "s", reading, proof, set())
    if case != "missing":
        for _ in range(2):
            bind_review_scope(db, "s", reading, proof, {fingerprint(proof)})
        assert db.execute("SELECT count(*) FROM metadata").fetchone()[0] == 1
    blob = zlib.compress(json.dumps(detail).encode())
    result = dict(rows=[(LOT, REF, "effective", json.dumps(row))], details=[(LOT, REF, blob)])
    def run():
        return document_state_rows(result, sources, ("c"*64, "d"*64), REV,
                                   history_records=history,
                                   review_scope=lambda i: approved_review_scope(db, i))
    first = run()
    assert first == run()
    assert first["details"] == [(LOT, REF, blob)]
    db.close()
    projected = json.loads(first["rows"][0][3])
    stored_page_state(projected, "effective")
    return projected


def test_ai_success_is_operational_only():
    row = project()
    assert row["page_state"] == row["state"] == "READY"
    assert row["page_state_reason"] == "AI_reviewed_success"
    assert row["coverage_basis"] == "unknown" and not row["independent_coverage_confirmed"]
    assert not row["operational_queue_eligible"]
    assert row["gap_evidence"][0]["disposition"] == "diagnostic"


@pytest.mark.parametrize("case", ["partial", "failed", "quarantine", "suspended", "obsolete",
                                  "conflict", "manual", "inactive", "wrong_page", "unknown",
                                  "incomplete", "missing", "excluded", "limited", "diagnostic",
                                  "conflicting_gap"])
def test_ai_review_does_not_override_holds(case):
    assert project(case)["page_state"] == {
        "excluded": "EXCLUDED", "limited": "CLOSED_WITH_LIMITATIONS",
    }.get(case, "REVIEW_REQUIRED")
