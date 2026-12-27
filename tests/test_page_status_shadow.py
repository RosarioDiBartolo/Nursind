"""Single-state shadow contract: no changes to legacy delivery/functional producers."""

import copy
import pytest
from core.workspace.page_status_shadow import STATES, derive_page_status, legacy_filter_values


@pytest.mark.parametrize(
    "row,stage,coverage,state,reason",
    [
        (
            {
                "state": "REVIEW_REQUIRED",
                "delivery_gap": False,
                "residual_gaps": [{}],
                "events": 40,
            },
            "effective",
            None,
            "READY",
            "diagnostic_residual",
        ),
        (
            {"state": "REVIEW_REQUIRED", "delivery_gap": True, "delivery_counts": {"critical": 2}},
            "effective",
            None,
            "REVIEW_REQUIRED",
            "operational_gap",
        ),
        (
            {
                "state": "REVIEW_REQUIRED",
                "delivery_gap": True,
                "delivery_counts": {"review_pending": 1},
                "review_status": "ok",
            },
            "effective",
            None,
            "REVIEW_REQUIRED",
            "operational_gap",
        ),
        (
            {"state": "BLOCKED", "delivery_gap": True, "delivery_counts": {"critical": 2}},
            "effective",
            None,
            "BLOCKED",
            "technical_block",
        ),
        (
            {
                "state": "REVIEW_REQUIRED",
                "delivery_gap": True,
                "delivery_counts": {"source_mismatch": 1},
            },
            "effective",
            None,
            "BLOCKED",
            "technical_block",
        ),
        (
            {"state": "CLOSED_WITH_LIMITATIONS", "delivery_gap": False, "manual_reviewed": True},
            "effective",
            None,
            "CLOSED_WITH_LIMITATIONS",
            "accepted_limitation",
        ),
        (
            {"state": "EXCLUDED", "delivery_gap": False},
            "effective",
            None,
            "EXCLUDED",
            "not_attendance",
        ),
        (
            {"state": "EXCLUDED", "delivery_gap": True},
            "effective",
            None,
            "REVIEW_REQUIRED",
            "operational_gap",
        ),
        (
            {"state": "READY", "events": 40},
            "effective",
            None,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        (
            {"state": "READY", "delivery_gap": False, "events": 40},
            "effective",
            "unknown",
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        (
            {"state": "READY", "delivery_gap": False, "events": 40},
            "parsed",
            None,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        ({"state": "READY", "events": 0}, "parsed", None, "REVIEW_REQUIRED", "coverage_unknown"),
        ({"state": "BLOCKED"}, "parsed", None, "BLOCKED", "technical_block"),
        (
            {"state": "READY", "delivery_gap": False, "delivery_counts": {"critical": 1}},
            "effective",
            None,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
        (
            {"state": "READY", "delivery_gap": False, "events": 0},
            "effective",
            "confirmed",
            "READY",
            "no_operational_gap",
        ),
        (
            {"state": "UNSUPPORTED", "delivery_gap": False},
            "effective",
            None,
            "REVIEW_REQUIRED",
            "coverage_unknown",
        ),
    ],
)
def test_precedence_and_insufficient_evidence(row, stage, coverage, state, reason):
    before = copy.deepcopy(row)
    result = derive_page_status(row, stage, coverage_assessment=coverage)
    assert (result["state"], result["reason"]) == (state, reason)
    assert result["state"] in STATES
    assert row == before


def test_ready_event_count_is_not_page_state_or_coverage_certificate():
    result = derive_page_status(
        {"state": "REVIEW_REQUIRED", "events": 71, "delivery_gap": False, "residual_gaps": [{}, {}]}
    )
    assert result["evidence"]["ready_event_count"] == 71
    assert result["evidence"]["residual_diagnostic_count"] == 2
    assert not result["independent_coverage_confirmed"]
    assert result["coverage_basis"] == "profile_only"
    assert derive_page_status({"state": "READY", "events": 71})["state"] == "REVIEW_REQUIRED"


@pytest.mark.parametrize(
    "history",
    [
        {"review_status": "ok"},
        {"review_status": "partial"},
        {"manual_reviewed": True},
        {"manual_classification": {"status": "stale"}},
    ],
)
def test_review_exposure_remains_diagnostic_only_not_a_state_override(history):
    result = derive_page_status(
        dict(
            history,
            state="REVIEW_REQUIRED",
            delivery_gap=True,
            delivery_counts={"ai_not_recovered": 3},
        )
    )
    assert result["state"] == "REVIEW_REQUIRED"
    assert result["review_history_present"] and result["diagnostic_only"]
    assert result["review_route"] == "diagnostic_only"
    assert not any(
        result[k]
        for k in (
            "operation_authorized",
            "recovery_eligible",
            "corrective_parse_eligible",
            "review_eligible",
            "gap_closure_eligible",
        )
    )


def test_reason_routes_use_selected_not_residual_evidences():
    row = {
        "state": "REVIEW_REQUIRED",
        "delivery_gap": True,
        "delivery_counts": {"critical": 1},
        "residual_gaps": [{"reason": "ocr_foo"}],
    }
    assert derive_page_status(row)["review_route"] == "verify_evidence"
    assert (
        derive_page_status(dict(row, operational_issues=[{"kind": "ocr_missing"}]))["review_route"]
        == "ocr"
    )
    assert (
        derive_page_status(dict(row, operational_issues=[{"kind": "parser_wrong_day"}]))[
            "review_route"
        ]
        == "parser"
    )
    assert (
        derive_page_status(dict(row, delivery_counts={"review_pending": 1}))["review_route"]
        == "human"
    )


def test_filter_mapping_combines_legacy_aliases_not_sixth_state():
    assert len(STATES) == 5
    assert legacy_filter_values("REVIEW_REQUIRED") == ("NEEDS_REVIEW", "NOT_EVALUATED")
    assert legacy_filter_values("READY") == ("READY",)
    with pytest.raises(ValueError):
        legacy_filter_values("NOT_EVALUATED")
