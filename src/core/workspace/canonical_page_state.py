"""Canonical page-state contract for the versioned Workspace projection.

Only trusted, source-bound assessment adapter results may be passed to
materialize_page_state. Stored rows are read, never re-derived in API or SQL.
"""

POLICY = "nursind.page_state.v2"
STATES = frozenset({"READY", "REVIEW_REQUIRED", "BLOCKED", "EXCLUDED", "CLOSED_WITH_LIMITATIONS"})
REASONS = {
    "READY": {"no_operational_gap", "diagnostic_residual", "published_delivery", "AI_reviewed_success"},
    "REVIEW_REQUIRED": {"operational_gap", "coverage_unknown", "geometry_gap"},
    "BLOCKED": {"technical_block"},
    "EXCLUDED": {"not_attendance"},
    "CLOSED_WITH_LIMITATIONS": {"accepted_limitation"},
}
COVERAGE_BASES = {"unknown", "user_attested", "independent_whole_page"}
OVERLAY_FIELDS = {
    "page_state_policy", "page_state", "page_state_reason", "page_state_stage",
    "coverage_basis", "coverage_reason", "independent_coverage_confirmed",
    "review_history_present", "diagnostic_only", "history_scope", "published_delivery",
    "published_delivery_binding", "selection_discrepancy", "operational_queue_eligible",
    "legacy_functional_state", "gap_evidence", "review_evidence", "selection_evidence_bound",
    "selected_gap_ids", "closure_evidence_bound", "legacy_selection_basis",
    "projection_technical_failure", "new_operational_gap_ids", "geometry_gap_ids", "ai_review_receipt_sha",
}


def sealed_projection_row(row, stage):
    """Original parser-proof input, separate from the Workspace state overlay."""
    if "page_state_policy" not in row:
        return row
    stored_page_state(row, stage)
    return {**{key: value for key, value in row.items() if key not in OVERLAY_FIELDS},
            "state": row["legacy_functional_state"]}


def _history(row, history_protected):
    status = row.get("review_status")
    return bool(
        history_protected
        or row.get("manual_reviewed")
        or row.get("manual_classification")
        or row.get("revision_statuses")
        or (status is not None and status != "not_reviewed")
    )


def materialize_page_state(row, stage, assessment=None, *, history_protected=False, history_scope="unknown",
                           published_delivery=False, ai_review_receipt_sha=None):
    """Single state derived at projection time; no profile-only READY fallback.

    assessment is output from the trusted coverage_assessment_shadow adapter
    for the exact current input. It is not a request/API field. No action
    authorization is inferred. Prior exposure is orthogonal to page state.
    """
    if stage not in ("parsed", "effective"):
        raise ValueError("invalid_page_stage")
    assessment = assessment or {}
    basis = assessment.get("coverage_basis_detail")
    if assessment.get("coverage_assessment") != "confirmed" or basis not in COVERAGE_BASES - {
        "unknown"
    }:
        basis = "unknown"
    if stage != "effective":
        basis = "unknown"
    selection = row.get("delivery_gap")
    counts = row.get("delivery_counts")
    valid_counts = isinstance(counts, dict) and all(
        type(n) is int and n >= 0 for n in counts.values()
    )
    positive = (
        {k: n for k, n in counts.items() if type(n) is int and n > 0}
        if isinstance(counts, dict)
        else {}
    )
    functional = row.get("legacy_functional_state", row.get("state"))
    protected = _history(row, history_protected or history_scope == "reviewed")
    closed_collision = (functional == "CLOSED_WITH_LIMITATIONS"
                        and positive == {"review_pending": 1}
                        and not row.get("selected_gap_ids")
                        and row.get("closure_evidence_bound") is True)

    if functional == "BLOCKED" or row.get("projection_technical_failure") or any(
        positive.get(k) for k in ("source_mismatch", "extraction_error")
    ):
        state, reason = "BLOCKED", "technical_block"
    elif functional == "EXCLUDED":
        state, reason = "EXCLUDED", "not_attendance"
    elif functional == "CLOSED_WITH_LIMITATIONS" and (not selection or closed_collision):
        state, reason = "CLOSED_WITH_LIMITATIONS", "accepted_limitation"
    elif stage != "effective" or type(selection) is not bool or not valid_counts:
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    elif (ai_review_receipt_sha and functional in {"READY", "REVIEW_REQUIRED"}
          and row.get("review_status") == "ok" and not row.get("manual_classification")
          and not row.get("manual_reviewed") and set(positive) <= {"critical", "review_pending"}):
        state, reason = "READY", "AI_reviewed_success"
    elif selection or row.get("new_operational_gap_ids"):
        state, reason = "REVIEW_REQUIRED", "operational_gap"
    elif positive:
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    elif published_delivery and functional in ("READY", "REVIEW_REQUIRED"):
        state, reason = "READY", "published_delivery"
    elif basis == "unknown" or functional not in ("READY", "REVIEW_REQUIRED"):
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    else:
        state, reason = (
            "READY",
            "diagnostic_residual" if functional == "REVIEW_REQUIRED" else "no_operational_gap",
        )

    # Concrete selected obligation only; unknown coverage is discoverable in
    # state filter, not an automatic OCR/parser/human campaign. Protected
    # pages are diagnostic-only, regardless of state or reason.
    operational_queue_eligible = (
        not protected and history_scope == "verified_clear"
        and stage == "effective" and reason in {"operational_gap", "technical_block"}
    )
    return dict(
        page_state_policy=POLICY,
        page_state=state,
        page_state_reason=reason,
        **({"ai_review_receipt_sha": ai_review_receipt_sha} if reason == "AI_reviewed_success" else {}),
        page_state_stage=stage,
        coverage_basis=basis,
        coverage_reason=assessment.get("coverage_reason")
        or "independent_whole_page_evidence_missing",
        independent_coverage_confirmed=basis == "independent_whole_page",
        review_history_present=protected,
        diagnostic_only=protected,
        history_scope="reviewed" if protected else history_scope,
        published_delivery=published_delivery and state == "READY",
        selection_discrepancy="closed_with_review_pending" if closed_collision else None,
        operational_queue_eligible=operational_queue_eligible,
        legacy_functional_state=functional,
    )


def geometry_review_candidate(row):
    """Only reopen an otherwise deliverable, unreviewed Effective page."""
    return (
        row.get("page_state_stage") == "effective" and row.get("page_state") == "READY"
        and row.get("review_status") == "not_reviewed"
        and row.get("review_history_present") is False and row.get("diagnostic_only") is False
        and not _history(row, row.get("history_scope") == "reviewed")
    )


def apply_geometry_review(row, gap_ids):
    """Last step of canonical projection. Never authorize operations from geometry."""
    if not gap_ids or not geometry_review_candidate(row):
        return row
    return dict(row, state="REVIEW_REQUIRED", page_state="REVIEW_REQUIRED",
                page_state_reason="geometry_gap", geometry_gap_ids=list(gap_ids),
                published_delivery=False, operational_queue_eligible=False)


def stored_page_state(row, stage):
    """Fail closed on stale projection rather than re-derive a second state."""
    state = row.get("page_state")
    reason = row.get("page_state_reason")
    if not (
        row.get("page_state_policy") == POLICY
        and row.get("page_state_stage") == stage
        and state in STATES
        and reason in REASONS[state]
        and row.get("coverage_basis") in COVERAGE_BASES
        and (reason != "AI_reviewed_success" or (
            stage == "effective" and row.get("review_status") == "ok"
            and row.get("diagnostic_only") is True
            and isinstance(row.get("ai_review_receipt_sha"), str)
            and len(row["ai_review_receipt_sha"]) == 64
            and set(row["ai_review_receipt_sha"]) <= set("0123456789abcdef")
        ))
        and (state != "READY" or row["coverage_basis"] != "unknown" or reason == "AI_reviewed_success"
             or (reason == "published_delivery" and row.get("published_delivery") is True))
        and type(row.get("diagnostic_only")) is bool
        and type(row.get("operational_queue_eligible")) is bool
        and not (row["diagnostic_only"] and row["operational_queue_eligible"])
        and (reason != "geometry_gap" or (
            stage == "effective" and not row["operational_queue_eligible"]
            and not row["diagnostic_only"] and row.get("review_history_present") is False
            and row.get("review_status") == "not_reviewed" and not row.get("published_delivery")
            and isinstance(row.get("geometry_gap_ids"), list) and row["geometry_gap_ids"]
        ))
    ):
        raise ValueError("canonical_page_state_projection_required")
    return state


def state_aliases(row, stage):
    """Compatibility field names, same value (never a second enum)."""
    state = stored_page_state(row, stage)
    return dict(
        state=state,
        page_state=state,
        delivery_state=state,
        delivery_reason=row["page_state_reason"],
    )


def sql_state(payload="q.payload"):
    """Read the persisted authoritative value; no parallel CASE policy."""
    return f"json_extract({payload},'$.page_state')"


def sql_reason(payload="q.payload"):
    return f"json_extract({payload},'$.page_state_reason')"


def sql_queue_eligible(payload="q.payload"):
    return f"json_extract({payload},'$.operational_queue_eligible')=1"


def filter_clause(values, state_column="s.page_state"):
    if not values or any(value not in STATES for value in values):
        raise ValueError("invalid_page_state_filter")
    bindings = list(dict.fromkeys(values))
    return f"{state_column} IN ({','.join('?' for _ in bindings)})", bindings


def require_canonical_projection(db, lots, stage, table="explorer_projection"):
    """Activation preflight; run once per projection generation, not every request.

    _require_projection must check the same new projection policy, so readers
    cannot mix old/new generations after this preflight.
    """
    if table not in ("explorer_projection", "preview_projection") or not lots:
        raise ValueError("invalid_projection_scope")
    placeholders = ",".join("?" for _ in lots)
    for (payload,) in db.execute(
        f"SELECT payload FROM {table} WHERE stage=? AND lot IN ({placeholders})", (stage, *lots)
    ):
        import json

        stored_page_state(json.loads(payload), stage)
