import json
import sqlite3

import pytest

from core.workspace.canonical_page_state import (
    STATES,
    filter_clause,
    materialize_page_state,
    require_canonical_projection,
    sql_state,
    sql_reason,
    sql_queue_eligible,
    state_aliases,
    stored_page_state,
)


def row(functional="READY", gap=False, **extra):
    return dict(state=functional, delivery_gap=gap, delivery_counts={}, **extra)


CONFIRMED = dict(coverage_assessment="confirmed", coverage_basis_detail="independent_whole_page")
MANUAL = dict(coverage_assessment="confirmed", coverage_basis_detail="user_attested")


@pytest.mark.parametrize(
    "r,stage,proof,expected,reason",
    [
        (row(), "effective", None, "REVIEW_REQUIRED", "coverage_unknown"),
        (row(events=50), "effective", None, "REVIEW_REQUIRED", "coverage_unknown"),
        (row("REVIEW_REQUIRED"), "effective", CONFIRMED, "READY", "diagnostic_residual"),
        (row(), "effective", MANUAL, "READY", "no_operational_gap"),
        (row("EXCLUDED"), "effective", None, "EXCLUDED", "not_attendance"),
        (
            row("CLOSED_WITH_LIMITATIONS"),
            "effective",
            None,
            "CLOSED_WITH_LIMITATIONS",
            "accepted_limitation",
        ),
        (row("BLOCKED"), "parsed", None, "BLOCKED", "technical_block"),
        (row(), "parsed", CONFIRMED, "REVIEW_REQUIRED", "coverage_unknown"),
        (
            row("REVIEW_REQUIRED", True),
            "effective",
            CONFIRMED,
            "REVIEW_REQUIRED",
            "operational_gap",
        ),
        (
            row(),
            "effective",
            {"coverage_assessment": "confirmed"},
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        (
            dict(row(), delivery_counts={"critical": 1}),
            "effective",
            CONFIRMED,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        (
            dict(row(), delivery_counts=None),
            "effective",
            CONFIRMED,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
    ],
)
def test_precedence(r, stage, proof, expected, reason):
    out = materialize_page_state(r, stage, proof)
    assert out["page_state"] == expected and out["page_state_reason"] == reason
    assert stored_page_state(out, stage) == expected
    aliases = state_aliases(out, stage)
    assert aliases["state"] == aliases["delivery_state"] == aliases["page_state"]


def test_reviewed_protection_is_orthogonal():
    protected = materialize_page_state(row(gap=True, review_status="ok"), "effective")
    assert protected["page_state"] == "REVIEW_REQUIRED" and protected["diagnostic_only"]
    assert protected["operational_queue_eligible"] is False
    inactive = materialize_page_state(row(gap=True), "effective", history_protected=True)
    assert inactive["diagnostic_only"] and not inactive["operational_queue_eligible"]
    unreviewed = materialize_page_state(row(gap=True), "effective")
    assert unreviewed["operational_queue_eligible"]
    assert not materialize_page_state(row(), "effective")["operational_queue_eligible"]
    manual = materialize_page_state(row(manual_reviewed=True), "effective", MANUAL)
    assert manual["page_state"] == "READY" and not manual["independent_coverage_confirmed"]


def test_sql_list_group_facets_aliases_use_one_persisted_field():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE explorer_projection(lot,ref,stage,payload)")
    inputs = [
        (row(), None),
        (row(gap=True), None),
        (row(gap=True, manual_reviewed=True), None),
        (row(), CONFIRMED),
        (row("EXCLUDED"), None),
        (row("CLOSED_WITH_LIMITATIONS"), None),
        (row("BLOCKED"), None),
    ]
    for i, (r, proof) in enumerate(inputs):
        p = {**r, **materialize_page_state(r, "effective", proof)}
        db.execute(
            "INSERT INTO explorer_projection VALUES(?,?,?,?)",
            ("L", str(i), "effective", json.dumps(p)),
        )
    require_canonical_projection(db, ("L",), "effective")
    cte = f"WITH s AS (SELECT ref,{sql_state('payload')} page_state,{sql_reason('payload')} page_state_reason,{sql_queue_eligible('payload')} eligible FROM explorer_projection)"
    facets = dict(db.execute(cte + " SELECT page_state,count(*) FROM s GROUP BY page_state"))
    assert set(facets) == STATES and facets["REVIEW_REQUIRED"] == 3
    for value, expected in [
        ("REVIEW_REQUIRED", 3),
        ("NEEDS_REVIEW", 2),
        ("NOT_EVALUATED", 1),
        ("READY", 1),
    ]:
        clause, args = filter_clause([value])
        assert (
            db.execute(cte + " SELECT count(*) FROM s WHERE " + clause, args).fetchone()[0]
            == expected
        )
    assert (
        db.execute(cte + " SELECT count(*) FROM s WHERE eligible").fetchone()[0] == 2
    )  # one unreviewed gap + blocked
    db.execute("INSERT INTO explorer_projection VALUES('L','stale','effective','{}')")
    with pytest.raises(ValueError, match="canonical_page_state_projection_required"):
        require_canonical_projection(db, ("L",), "effective")
    with pytest.raises(ValueError):
        stored_page_state({}, "effective")
