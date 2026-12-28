"""Shadow contract for one page state. Not wired to operational producers.

The existing delivery selection remains authoritative during the transition.
A profile-evaluated READY does not establish independent visual completeness.
"""

from core.workspace.preactivation_delivery import legacy_describe_delivery as describe_delivery

STATES = frozenset({"READY", "REVIEW_REQUIRED", "BLOCKED", "EXCLUDED", "CLOSED_WITH_LIMITATIONS"})
LEGACY_REVIEW_STATES = ("NEEDS_REVIEW", "NOT_EVALUATED")


def legacy_filter_values(state):
    """Migration mapping; canonical review requires a union, not one legacy predicate."""
    if state not in STATES:
        raise ValueError("Unknown canonical page state")
    return LEGACY_REVIEW_STATES if state == "REVIEW_REQUIRED" else (state,)


def _positive_counts(counts):
    return {str(k): v for k, v in (counts or {}).items() if type(v) is int and v > 0}


def _review_history(row):
    # Exposure protects the page, but never proves success, closure or coverage.
    status = row.get("review_status")
    return bool(
        row.get("manual_reviewed")
        or row.get("manual_classification")
        or (status is not None and status != "not_reviewed")
    )


def _review_route(row, counts, reason, protected):
    """A reason can identify a technical domain, not grant permission to act."""
    if protected:
        return "diagnostic_only"
    if reason == "coverage_unknown":
        return "verify_coverage"
    if reason != "operational_gap":
        return None
    explicit = {
        str(issue.get("kind", ""))
        for issue in row.get("operational_issues", ())
        if isinstance(issue, dict)
    }
    # Do not infer the domain from non-selected residual gaps or generic counts.
    routes = set()
    if any(key.startswith("ocr_") for key in explicit):
        routes.add("ocr")
    if any(key.startswith("parser_") for key in explicit):
        routes.add("parser")
    if counts.get("review_pending") or counts.get("ai_not_recovered"):
        routes.add("human")
    return routes.pop() if len(routes) == 1 else "verify_evidence"


def derive_page_status(row, stage="effective", *, coverage_assessment=None):
    """Return one of five canonical states from source-bound projected evidence.

    coverage_assessment is optional explicit independent evidence, 'confirmed'
    or 'unknown'. Missing legacy assessment is not visual confirmation:
    a current, explicit delivery selection can establish only profile readiness.
    An explicit unknown assessment vetoes READY; it does not turn a known
    exclusion, accepted limitation or technical block into a new state.
    """
    if coverage_assessment not in (None, "confirmed", "unknown"):
        raise ValueError("Invalid coverage assessment")
    counts = _positive_counts(row.get("delivery_counts"))
    selected = row.get("delivery_gap")
    selection_known = type(selected) is bool
    functional = row.get("state")
    technical = functional == "BLOCKED" or any(
        counts.get(k) for k in ("source_mismatch", "extraction_error")
    )
    evaluated = stage == "effective" and selection_known
    protected = _review_history(row)

    if technical:
        state, reason = "BLOCKED", "technical_block"
    elif not evaluated:
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    elif selected:
        # The operational selection is a specific evidence projection, not
        # all technical alerts. Never use review exposure to cancel it.
        state, reason = "REVIEW_REQUIRED", "operational_gap"
    elif counts:
        # A contradictory false selection with nonzero obligations is unsafe.
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    elif functional == "EXCLUDED":
        state, reason = "EXCLUDED", "not_attendance"
    elif functional == "CLOSED_WITH_LIMITATIONS":
        state, reason = "CLOSED_WITH_LIMITATIONS", "accepted_limitation"
    elif coverage_assessment == "unknown" or functional not in ("READY", "REVIEW_REQUIRED"):
        state, reason = "REVIEW_REQUIRED", "coverage_unknown"
    else:
        state = "READY"
        reason = "diagnostic_residual" if functional == "REVIEW_REQUIRED" else "no_operational_gap"

    # Legacy interpretation is diagnostic comparison only; never use it to
    # emit a second page status badge. Non-effective is stage metadata.
    legacy = describe_delivery(row, stage)
    coverage_basis = (
        "unknown"
        if not evaluated or coverage_assessment == "unknown" or reason == "coverage_unknown"
        else "confirmed"
        if coverage_assessment == "confirmed"
        else "profile_only"
    )
    residual = row.get("residual_gaps")
    events = row.get("events")
    return dict(
        state=state,
        reason=reason,
        stage=stage,
        evaluation="effective_selection"
        if evaluated
        else "stage_not_effective"
        if stage != "effective"
        else "selection_missing",
        coverage_basis=coverage_basis,
        independent_coverage_confirmed=coverage_basis == "confirmed",
        review_history_present=protected,
        diagnostic_only=protected,
        # No admission or operational queue from this shadow, even if unreviewed.
        operation_authorized=False,
        recovery_eligible=False,
        corrective_parse_eligible=False,
        review_eligible=False,
        gap_closure_eligible=False,
        review_route=_review_route(row, counts, reason, protected),
        evidence=dict(
            delivery_selection_known=evaluated,
            operational_counts=counts if evaluated else {},
            residual_diagnostic_count=len(residual) if isinstance(residual, list) else None,
            ready_event_count=events if type(events) is int and events >= 0 else None,
        ),
        comparison=dict(
            legacy_functional=functional,
            legacy_delivery=legacy["delivery_state"],
            legacy_delivery_reason=legacy["delivery_reason"],
        ),
    )
