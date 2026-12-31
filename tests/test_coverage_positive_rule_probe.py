from core.workspace.canonical_page_state import materialize_page_state
from core.workspace.coverage_positive_rule_probe import metadata_rules, m5_rules, ocr_proposals
from core.workspace.historical_review_coverage import reconcile_semantic_gold
from test_historical_review_coverage import gold_fixture, REV


def _ocr_fixture():
    rows, words, events = {}, [], []
    for day in range(1, 5):
        line = f"l{day}"
        iso = f"2024-01-{day:02}"
        rows[line] = dict(date=iso, weekday_mismatch=False)
        for col, text in enumerate((f"{day:02}", "E0800P", "u0800*")):
            i = len(words)
            words.append(dict(word_index=i, line_id=line, text=text,
                              x0=col*10, x1=col*10+7, y0=day*5, y1=day*5+4))
            if col and day != 3:
                events.append(dict(id=f"e{i}", value=dict(date=iso, event_kind=text[0].upper(),
                                                          event_time_hhmm="08:00"),
                                   anchor=dict(layout_revision="rev", word_indices=[i])))
    ctx = dict(row_dates=rows, period="2024-01", spatial_context=dict(width=100, words=words))
    return dict(integration_context=ctx, geometry=dict(layout_revision="rev")), events, words


def test_ocr_two_explicit_opposite_punches_at_same_minute_are_distinct():
    page, events, words = _ocr_fixture()
    events[0]["anchor"] = {}
    events[0]["value"]["source_origin"] = "documentary_verified"
    out = ocr_proposals(page, events)
    assert out["status"] == "proposal" and out["reason"] == "partial_explicit_ocr"
    assert out["changes"] == [
        dict(action="add", target=None, before=None, after=("2024-01-03", d, "08:00"), words=[i])
        for i, d in ((7, "E"), (8, "U"))
    ]
    words[7]["text"], words[8]["text"] = "£0800", "01422"
    out = ocr_proposals(page, events)
    assert out["status"] == "hold" and not out["changes"]
    assert [(v["direction"], v["time"]) for v in out["review"]] == [(None, "08:00"), (None, "14:22")]
    assert all(v["action"] == "inspect" and "after" not in v for v in out["review"])
    words[7]["text"], words[8]["text"] = "0800", "1422"
    assert ocr_proposals(page, events)["status"] == "text_match"


def test_ocr_broken_day_needs_both_neighbors_and_printed_weekday():
    page, events, words = _ocr_fixture()
    dates = page["integration_context"]["row_dates"]
    del dates["l3"]
    words[6]["text"], words[8]["text"] = "me*0.3", "u0800+"
    assert len(ocr_proposals(page, events)["changes"]) == 2
    words[6]["text"] = "lu*0.3"
    assert not ocr_proposals(page, events)["changes"]
    words[6]["text"] = "me*0.3"
    del dates["l4"]
    assert not ocr_proposals(page, events)["changes"]


def test_ocr_hypothetical_digit_is_never_an_addition():
    page, events, words = _ocr_fixture()
    words[7]["text"], words[8]["text"] = "El055s", "U2400"
    out = ocr_proposals(page, events)
    assert out["status"] == "hold" and not out["changes"]
    assert [(c["date"], c["direction"], c["time"]) for c in out["review"]] == [("2024-01-03", "E", "?0:55")]


def test_ocr_conflicts_geometry_repeated_cells_and_stale_anchors_abstain():
    page, events, words = _ocr_fixture()
    events[0]["anchor"]["layout_revision"] = "old"
    assert ocr_proposals(page, events)["reason"] == "stale_anchor"
    events[0]["anchor"] = dict(layout_revision="rev", word_indices=[7])
    words[8]["y0"] += 5
    assert not ocr_proposals(page, events)["changes"]
    events[0]["anchor"] = {}
    words.append(dict(words[7], word_index=90))
    assert not ocr_proposals(page, events)["changes"]
    words[-1]["word_index"] = 7
    assert ocr_proposals(page, events)["reason"] == "invalid_ocr_context"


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
    unknown = materialize_page_state(actual_gap, "effective")
    assert unknown["page_state_reason"] == "operational_gap"
    assert not unknown["operational_queue_eligible"]
    clear = dict(history_scope="verified_clear")
    assert materialize_page_state(actual_gap, "effective", **clear)["operational_queue_eligible"]
    protected = materialize_page_state(actual_gap, "effective", history_protected=True, **clear)
    assert protected["diagnostic_only"] and not protected["operational_queue_eligible"]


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
