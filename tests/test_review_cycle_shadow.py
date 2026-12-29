from copy import deepcopy

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.analysis_region_links import accessory_clock
from core.workspace.attendance_medium import archive_index, diagnostic_receipt, load_receipt
from core.workspace.review_cycle.shadow import compare
from test_analysis_expectations import page_fixture
from test_attendance_medium import archive_fixture
from test_attendance_preview import workspace_fixture


@pytest.mark.parametrize("text", ["E07:12[01]", "e0712-1234", "U21.23[4321]", "U2123-09"])
def test_accessory_clock_reuses_gap_without_punch_lanes(text):
    p = page_fixture(text)
    p["diagnostics"].update(columns=[], punches=[])
    anchor = dict(layout_revision=p["geometry"]["layout_revision"], word_indices=[2])
    p["gaps"] = [dict(gap_id="prior", type="unresolved_event", status="OPEN", anchor=anchor)]
    before = deepcopy(p)
    result = evaluate_page(p, p)
    (mark,) = [m for search in result["searches"] for m in search.get("marked_times", [])]
    assert mark["reason"] == "CLOCK_WITH_NUMERIC_CODE" and mark["gap_ids"] == ["prior"]
    assert len(result["gaps"]) == 1 and p == before
    p["entities"].append(dict(id="already", type="event", anchor=anchor, parent_id="row-r3"))
    result = evaluate_page(p, p)
    (mark,) = [m for search in result["searches"] for m in search.get("marked_times", [])]
    assert mark["reason"] == "REPRESENTED_TOKEN" and not mark["gap_ids"]


@pytest.mark.parametrize(
    "text",
    [
        "-04",
        "E07120",
        "E10:00[0]",
        "E07:60-00",
        "E07:12p-12",
        "U2359-03A",
        "E00:00[01]",
        "U2400-00",
        "E07:12[03]-03",
        "E0712U0830",
        "E721-12",
        "U08:00(02]",
        "TOTALE07:00-11",
    ],
)
def test_exclude_ambiguous_or_unqualified(text):
    assert not accessory_clock(text)


def pair(token="E07:12[01]"):
    word = dict(text=token, word_index=5, x0=10, y0=20, x1=15, y1=24, confidence=47)
    old = dict(width=100, height=100, rotation_ccw=0, words=[word])
    new = dict(old, words=[dict(word, word_index=42, confidence=97)])
    rev = fingerprint(old)
    anchor = dict(word_indices=[5], boxes=[[0.1, 0.2, 0.15, 0.24]], layout_revision=rev)
    gap = dict(
        gap_id="g",
        anchor=anchor,
        status="OPEN",
        type="ocr_quality",
        reason="low_confidence_date_or_clock",
    )
    event = dict(
        id="e",
        type="event",
        anchor=anchor,
        value=dict(event_kind="E", event_time_hhmm="07:12", event_ts="2024-01-03 07:12:00"),
    )
    return new, old, dict(geometry=dict(layout_revision=rev), entities=[event], gaps=[gap])


def test_agreement_is_not_a_published_transition():
    data = pair()
    before = deepcopy(data)
    result = compare(*data)
    assert result["candidate"] == "READY" and "baseline" not in result
    assert result["review_only"] and result["matches"][0]["medium"] == 42
    assert data == before
    data[2]["gaps"].append(dict(status="OPEN", type="page_review", reason="unknown", gap_id="other"))
    assert compare(*data)["candidate"] == "REVIEW_REQUIRED"
    assert compare(*pair("E0712"))["baseline"] == "READY"


def test_reject_stale_repeated_weak_or_conflicting_readings():
    for changes in (dict(text="U07:12[01]"), dict(confidence=80), dict(x0=50, x1=55)):
        new, old, page = pair()
        new["words"][0].update(changes)
        assert not compare(new, old, page)["matches"]
    new, old, page = pair()
    new["words"].append(dict(new["words"][0], word_index=43))
    assert not compare(new, old, page)["matches"]
    new, old, page = pair()
    page["entities"][0]["excluded"] = True
    assert not compare(new, old, page)["matches"]
    assert compare(dict(new, rotation_ccw=90), old, page)["reason"] == "different_frames"


def test_nested_rectangles_do_not_imply_whole_page_coverage():
    new, old, page = pair()
    new["words"][0].update(x0=7.5, x1=17.5)
    page.update(page_ref="fixture", page_record={}, integration_context={"targets": {}})
    row = dict(history_scope="archive_unknown", review_status="not_reviewed", coverage_basis="unknown")
    result = compare(new, old, page, row)
    assert result["candidate"] == "READY" and not result["matches"][0]["strict_box"]
    assert result["hypothetical_reason"] == "coverage_unknown"
    new["words"][0].update(x0=5, x1=15)
    assert not compare(new, old, page)["matches"]


def test_diagnostic_receipt_retains_operational_and_blind_exclusions(tmp_path):
    _, _, ref, source = workspace_fixture(tmp_path)
    root, _, old, digest = archive_fixture(tmp_path, source)
    index = archive_index(root)
    index[2]["decisions"][f"{digest}-1"].update(scope="history_uncertain", current_ref=ref)
    assert diagnostic_receipt(index, digest, 1, "lot", ref, old)[1]["receipt_sha256"]
    with pytest.raises(ValueError, match="protected"):
        load_receipt(index, digest, 1, "lot", old)
    with pytest.raises(ValueError, match="reference"):
        diagnostic_receipt(index, digest, 1, "lot", "other", old)
    index[1][digest, 1]["blind"] = True
    with pytest.raises(ValueError, match="excluded"):
        diagnostic_receipt(index, digest, 1, "lot", ref, old)
