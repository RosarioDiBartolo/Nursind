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
from core.workspace.canonical_projection_materializer import project_state_row
from core.workspace.page_query import query_pages
from core.workspace.page_state_storage import history_context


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
    assert not unreviewed["operational_queue_eligible"]
    assert materialize_page_state(row(gap=True), "effective",
                                  history_scope="verified_clear")["operational_queue_eligible"]
    assert not materialize_page_state(row(), "effective")["operational_queue_eligible"]
    manual = materialize_page_state(row(manual_reviewed=True), "effective", MANUAL)
    assert manual["page_state"] == "READY" and not manual["independent_coverage_confirmed"]


def test_published_delivery_retains_unknown_coverage_without_admitting_recovery():
    projected = project_state_row(row(), "effective", published_delivery=True)
    assert projected["state"] == stored_page_state(projected, "effective") == "READY"
    assert projected["page_state_reason"] == "published_delivery"
    assert projected["coverage_basis"] == "unknown"
    assert not projected["independent_coverage_confirmed"]
    assert not projected["operational_queue_eligible"]


def test_closed_review_pending_requires_bound_limitation_and_no_selected_gap():
    gap = dict(row("CLOSED_WITH_LIMITATIONS", True),
               delivery_counts={"review_pending": 1}, closure_evidence_bound=True)
    closed = project_state_row(gap, "effective")
    assert closed["state"] == "CLOSED_WITH_LIMITATIONS"
    assert closed["selection_discrepancy"] == "closed_with_review_pending"
    assert closed["gap_evidence"][0]["disposition"] == "diagnostic"
    assert project_state_row(dict(gap, selected_gap_ids=["g1"]), "effective")["state"] == "REVIEW_REQUIRED"
    assert project_state_row(dict(gap, closure_evidence_bound=False), "effective")["state"] == "REVIEW_REQUIRED"


def test_historical_scope_is_physically_bound_and_never_grants_clearance():
    projection = dict(row(gap=True), ref="p1", source_sha256="source", page=7)
    archive = {"p1": ("SCOPED_INVENTORY_NONINTERSECTION_ONLY", "source", 7, [])}
    result = project_state_row(projection, "effective", **history_context({}, archive, projection))
    assert result["history_scope"] == "scoped_nonintersection"
    assert not result["operational_queue_eligible"]
    changed = dict(projection, page=8)
    assert history_context({}, archive, changed)["history_scope"] == "archive_binding_changed"
    assert history_context({None: [{"source": "detached"}]}, {}, changed)["history_scope"] == "detached_unknown"


def test_workspace_filters_and_group_counts_use_materialized_state():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE pages(lot,ref,doc,number,ordinal,employee,filename);
        CREATE TABLE explorer_projection(lot,ref,stage,payload,ready,open_gaps,ai_missing,period_eligible);
    """)
    evidence = [
        project_state_row(row("READY"), "effective"),
        project_state_row(row("REVIEW_REQUIRED", True, review_status="ok"), "effective"),
        project_state_row(row(), "effective", published_delivery=True),
        project_state_row(row("BLOCKED"), "effective", history_scope="verified_clear"),
    ]
    for ref, projected in enumerate(evidence, 1):
        db.execute("INSERT INTO pages VALUES('L',?,'D',?,?,'','')", (ref, ref, ref))
        db.execute("INSERT INTO explorer_projection VALUES('L',?,'effective',?,1,0,0,0)",
                   (ref, json.dumps(projected)))
    args = dict(offset=0, limit=10, stage="effective", employee="", name="", missing_period=False)
    listed = query_pages(db, ("L",), group_by="none", filters={"delivery_state": ["REVIEW_REQUIRED"]},
                         open_only=False, **args)
    grouped = query_pages(db, ("L",), group_by="document", filters={"state": ["REVIEW_REQUIRED"]},
                          open_only=False, **args)
    queue = query_pages(db, ("L",), group_by="none", filters={}, open_only=True, **args)
    assert listed["total"] == grouped["rows"][0]["delivery_review_pages"] == 2
    assert all(r["state"] == r["detail"]["delivery_state"] == "REVIEW_REQUIRED" for r in listed["rows"])
    assert queue["total"] == queue["filtered_summary"]["operational_queue_pages"] == 1
    assert queue["rows"][0]["state"] == "BLOCKED"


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
        p = {**r, **materialize_page_state(r, "effective", proof, history_scope="verified_clear")}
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
