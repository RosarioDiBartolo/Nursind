import copy

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.historical_review_coverage import reconcile_complete_ai_review
from core.workspace.integrated_review import (
    decision, permits_history, unresolved_conflict,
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
