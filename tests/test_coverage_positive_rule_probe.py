from core.workspace.canonical_page_state import materialize_page_state
from core.workspace.coverage_positive_rule_probe import metadata_rules, m5_rules
from core.workspace.historical_review_coverage import reconcile_semantic_gold
from test_historical_review_coverage import gold_fixture, REV


def fixture():
    dates = {f"r{i}": {"date": f"2021-02-{i:02}", "weekday_mismatch": False} for i in range(1, 29)}
    words = [dict(word_index=i, line_id=f"r{i}", text="E08:00", x0=10, x1=12) for i in (1, 2)]
    events = [
        dict(
            id=f"e{i}",
            type="event",
            value=dict(
                event_ts=f"2021-02-{i:02}T08:00:00", event_time_hhmm="08:00", event_kind="E"
            ),
            anchor=dict(word_indices=[i]),
        )
        for i in (1, 2)
    ]
    page = dict(
        entities=events,
        integration_context=dict(
            period="2021-02", row_dates=dates, spatial_context=dict(words=words, width=100)
        ),
    )
    row = dict(state="READY", delivery_gap=False, delivery_counts={}, events=2)
    return row, page


def test_row_clock_rule_is_diagnostic_and_missing_anchor_is_not_semantic_failure():
    row, page = fixture()
    rules = metadata_rules(row, page)
    assert rules["profile_full_month_rows"] and rules["profile_full_rows_explicit_clock_bijection"]
    assert rules["profile_full_rows_supported_lane_clock_bijection"]
    # Graphic anchor absent: lexical unique tuple remains provable, lane
    # inference abstains because it cannot establish positive geometry.
    page["entities"][0]["anchor"] = {}
    page["entities"][1]["anchor"] = {}
    rules = metadata_rules(row, page)
    assert rules["profile_full_rows_explicit_clock_bijection"]
    assert not rules["profile_full_rows_supported_lane_clock_bijection"]
    assert materialize_page_state(row, "effective")["page_state"] == "REVIEW_REQUIRED"


def test_empty_attendance_requires_positive_evidence_not_absence_ocr():
    row, page = fixture()
    row["events"] = 0
    page["entities"] = []
    page["integration_context"]["spatial_context"]["words"] = []
    rules = metadata_rules(row, page)
    assert (
        rules["profile_full_month_rows"] and not rules["profile_full_rows_explicit_clock_bijection"]
    )
    assert not rules["profile_full_rows_supported_lane_clock_bijection"]
    s, b, g, r, d = gold_fixture()
    g["events"] = []
    b["stages"]["effective"]["events"] = []
    r["events"] = 0
    d["page"]["entities"] = []
    result = reconcile_semantic_gold(
        s, b, g, b, r, d, ("c" * 64, "d" * 64), REV, approved_gold_artifact=True
    )
    assert result["candidate_basis"] == "historical_semantic_attested"
    assert result["events"] == 0 and result["publication"] == "PROPOSAL_ONLY"
    # Explicit approved empty proof can make READY; no promotion until accepted.
    assert (
        materialize_page_state(
            row,
            "effective",
            dict(coverage_assessment="confirmed", coverage_basis_detail="user_attested"),
        )["page_state"]
        == "READY"
    )


def test_partial_repair_and_review_cli_guard():
    # The 89 verified repairs are occurrence-scoped, not a whole-page
    # attestation. Even a clean profile does not certify complete coverage.
    row = dict(state="READY", delivery_gap=False, delivery_counts={}, events=89)
    state = materialize_page_state(row, "effective")
    assert (
        state["page_state"] == "REVIEW_REQUIRED"
        and state["page_state_reason"] == "coverage_unknown"
    )
    assert not state["operational_queue_eligible"]
    actual_gap = dict(row, delivery_gap=True)
    assert materialize_page_state(actual_gap, "effective")["operational_queue_eligible"]
    assert not materialize_page_state(actual_gap, "effective", history_protected=True)[
        "operational_queue_eligible"
    ]


def test_unresolved_or_incomplete_positive_rule_abstains():
    row, page = fixture()
    page["integration_context"]["row_dates"].pop("r28")
    assert not metadata_rules(row, page)["profile_full_month_rows"]
    shadow = dict(
        coverage_status="INDETERMINATE",
        scope="partial",
        metrics={
            "effective": {
                "functional_state": "READY",
                "recognized_rows": 28,
                "row_issue": None,
                "day_support_ratio": 1,
                "observed_anchor_ratio": 1,
                "evaluated_occurrences": 20,
                "uncertain": 1,
                "reasons": {},
            }
        },
    )
    r = m5_rules(shadow)
    assert (
        r["m5_ready_rows_clocks_anchors"]
        and not r["m5_ready_strict_no_uncertain"]
        and not r["m5_actual_supported"]
    )
