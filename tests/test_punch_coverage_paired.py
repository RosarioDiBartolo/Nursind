"""Synthetic M5 stage attribution, independent of any evaluation corpus."""

from copy import deepcopy

import pytest

from core.punch_coverage.benchmarks.metrics import score_case
from core.punch_coverage.benchmarks.paired import paired_summary


def page(key, parsed, effective, signal="SUSPECT", *, physical=False, hold=None):
    identity = dict(sample_id=key, source_digest="a" * 64, layout_revision="b" * 64)
    status = "physical_limitation" if physical else "complete_readable"
    event = dict(date="2001-02-03", time="09:10", direction="E")
    gold = dict(identity, events=[event], label_status=status)
    stages = {}
    for stage, count in (("parsed", parsed), ("effective", effective)):
        prediction = dict(
            identity,
            events=[event] * count,
            functional_state="READY",
            coverage_state=signal,
            recovery_state=hold,
        )
        stages[stage] = score_case(gold, prediction)
    return dict(sample_id=key, label_status=status, physical_limit=physical, stages=stages)


def test_one_signal_across_stages_preserves_repaired_and_new_defects():
    pages = [
        page("repaired", 0, 1),
        page("both_exact", 1, 1),
        page("new_duplicate", 1, 2),
        page("missing", 0, 0, "INDETERMINATE"),
        page("no_run", 1, 0, "NOT_RUN"),
        page("unknown", 1, 2, physical=True),
    ]
    baseline = deepcopy(pages)
    result = paired_summary(iter(pages))
    assert pages == baseline
    assert sum(t["count"] for t in result["transitions"]) == result["pages"] == 6
    assert result["effective"] == {
        "suspect_precision_adjudicated": 1 / 3,
        "suspect_recall": 1 / 3,
        "suspect_defect": 1,
        "suspect_exact": 2,
        "suspect_unknown": 1,
        "suspect_exact_with_parsed_defect": 1,
        "ready": 6,
        "false_ready": 3,
        "false_ready_suspect": 1,
        "ready_unknown": 1,
        "physical_hold_required": 1,
        "physical_hold_recorded": 0,
    }


def test_known_omission_on_partial_page_still_requires_hold():
    p = page("partial", 1, 0, physical=True, hold="HOLD_LIMITATION")
    result = paired_summary([p])["effective"]
    assert result["false_ready"] == result["physical_hold_required"] == 1
    assert result["physical_hold_recorded"] == 1
    assert result["ready_unknown"] == 0


def test_no_adjudicated_signal_or_defect_has_no_rate():
    result = paired_summary([page("partial", 1, 1, physical=True)])["effective"]
    assert result["suspect_precision_adjudicated"] is None
    assert result["suspect_recall"] is None


def test_physical_page_cannot_be_a_complete_control():
    p = page("partial", 1, 1, physical=True)
    for case in p["stages"].values():
        case.update(complete_reference=True, defect=False)
    with pytest.raises(ValueError, match="unpaired_scores"):
        paired_summary([p])


def test_one_marker_cannot_cancel_a_real_midnight_punch_or_repeated_extra():
    identity = dict(sample_id="midnight", source_digest="a" * 64, layout_revision="b" * 64)
    midnight = dict(date="2001-02-03", time="00:00", direction="E")
    gold = dict(
        identity,
        events=[midnight],
        printed_midnight_markers=[midnight],
        label_status="complete_readable",
    )
    for count, expected in [(0, (0, 0, 0)), (1, (1, 0, 0)), (2, (1, 1, 0)), (3, (1, 1, 1))]:
        result = score_case(
            gold, dict(identity, events=[midnight] * count, functional_state="READY")
        )
        assert (
            result["matched"],
            result["markers_represented"],
            result["confirmed_extra"],
        ) == expected
        assert result["missing"] == int(count == 0)


@pytest.mark.parametrize(
    "field,value",
    [
        ("sample_id", "other"),
        ("coverage_state", "NOT_RUN"),
        ("expected", 2),
        ("label_status", "uncertain"),
    ],
)
def test_reject_duplicate_and_unpaired_case(field, value):
    p = page("first", 1, 1)
    with pytest.raises(ValueError, match="duplicate_sample_id"):
        paired_summary([p, p])
    p["stages"]["parsed"][field] = value
    with pytest.raises(ValueError, match="unpaired_scores"):
        paired_summary([p])
