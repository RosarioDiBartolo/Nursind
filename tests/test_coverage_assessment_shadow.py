from collections import Counter
from copy import deepcopy
from datetime import date

import pytest

from core.pipeline.fingerprints import fingerprint
from core.semantic.page_classification import SCHEMA as CLASS_SCHEMA, evidence_identity
from core.workspace.coverage_assessment_shadow import (
    SCHEMA,
    assess_manual_attestation,
    assess_receipt,
    native_empty,
    page_binding,
    stream_assessments,
)

LOT, REF, REV = "Blocco 1/L/artifacts", "r", 9


def _zero_month(columns=False, detached=False, missing_right=False):
    layout = dict(page_no=1, width=200, height=400, words=[], lines=[])
    rows, dates = [], []

    def line(key, top, cells):
        indexes = []
        for x, text in cells:
            index = len(layout["words"])
            indexes.append(index)
            layout["words"].append(dict(word_index=index, line_id=key, text=text,
                                        x0=x, x1=x + 10, y0=top, y1=top + 6))
        layout["lines"].append(dict(line_id=key, word_indices=indexes))

    header = [(2, "GG"), (40, "Timbrature"), (150, "Giustificativi")]
    lanes = []
    if columns:
        header = [(2, "Data"), (40, "_E_n_t_-_1_"), (90, "Usc-1"), (150, "Mens")]
        lanes = [dict(line_id="head", direction=d, center=x, geometry="observed")
                 for d, x in (("E", 45), ("U", 95))]
    line("head", 0, header)
    for day in range(1, 30):
        when = date(2024, 2, day)
        key = str(day)
        dow = ("LU", "MA", "ME", "GI", "VE", "SA", "DO")[when.weekday()]
        cells = [(2, f"{day:02d}"), (20, dow)]
        if not (missing_right and day == 14):
            cells.append((150, "GG:ASSENZA"))
        line(key, day * 10, cells)
        rows.append(dict(line_id=key))
        dates.append(dict(line_id=key, day=day, date=when.isoformat(), dow=dow, weekday_mismatch=False))
    if detached:
        line("fragment", 107, [(74, "0?:3?")])
    digest = fingerprint(layout)
    rec = dict(page_kind="events_table", source_digest="b" * 64, page_ref=REF, page_no="1",
               page_year="2024", page_month="2", year_month_source="header",
               events_extracted="0", events_dropped_missing_year_month="0", parse_error="")
    return dict(page_ref=REF, page_record=rec,
                geometry=dict(layout_revision=digest, width=200, height=400),
                integration_context=dict(page=dict(rec), spatial_context=layout),
                diagnostics=dict(layout_revision=digest, rows=rows, row_dates=dates,
                                 signals=dict(native_text=True), columns=lanes,
                                 punches=[], uncertain=[], geometry_issues=[]))


@pytest.mark.parametrize("columns,lanes", [(False, 1), (True, 2)])
def test_native_empty_requires_whole_band_with_two_witnesses(columns, lanes):
    sample = _zero_month(columns)
    before = deepcopy(sample)
    assert native_empty(sample, []) == dict(status="empty_supported", reason="native_grid_bounded",
                                             basis="native_layout", days=29, lanes=lanes)
    assert sample == before
    assert native_empty(_zero_month(columns, detached=True), [])["reason"] == "occupied_native_band"
    assert native_empty(_zero_month(columns, missing_right=True), [])["reason"] == "missing_row_witness"
    assert native_empty(sample, [{}])["reason"] == "events_not_empty"
    sample["page_record"]["page_kind"] = "non_attendance"
    assert native_empty(sample, [])["status"] == "empty_supported"


@pytest.mark.parametrize("damage", [
    lambda p: p["page_record"].update(extraction_method="ocr"),
    lambda p: p["page_record"].update(parse_error="failed"),
    lambda p: p["diagnostics"]["signals"].update(native_text=False),
    lambda p: p["integration_context"]["page"].update(source_digest="f" * 64),
    lambda p: p["integration_context"]["spatial_context"]["words"].pop(),
    lambda p: p["diagnostics"]["row_dates"].pop(),
    lambda p: p["diagnostics"]["row_dates"][0].update(date=None),
    lambda p: p["diagnostics"]["columns"][0].update(geometry="inferred"),
    lambda p: p["diagnostics"]["columns"][0].update(direction="U"),
    lambda p: p["diagnostics"]["punches"].append({"status": "unresolved"}),
    lambda p: p["page_record"].update(events_dropped_missing_year_month="1"),
    lambda p: p.clear(),
])
def test_native_empty_fails_closed(damage):
    sample = _zero_month(columns=True)
    damage(sample)
    assert native_empty(sample, [])["status"] == "hold"


def fixture():
    layout = {"page_no": 1, "rotation_ccw": 0}
    page = {
        "page_ref": REF,
        "page_record": {"source_digest": "a" * 64, "page_no": 1},
        "geometry": {
            "rotation_ccw": 0,
            "layout_revision": fingerprint(layout),
            "width": 100,
            "height": 200,
        },
        "integration_context": {
            "page": {"source_digest": "a" * 64},
            "spatial_context": layout,
            "revision": "b" * 64,
        },
        "entities": [
            {
                "id": "e1",
                "type": "event",
                "value": {
                    "event_ts": "2021-01-03T08:00:00",
                    "event_time_hhmm": "08:00",
                    "event_kind": "E",
                },
                "anchor": {},
            }
        ],
        "gaps": [],
        "quality": {},
    }
    identity = page_binding(LOT, REF, page, "c" * 64, "d" * 64, REV)
    receipt = dict(
        schema=SCHEMA,
        method="source_only_gold_verified",
        identity=identity,
        scope="whole_page",
        label_status="complete_readable",
        review_completed=True,
        independent_validation=True,
        full_page_inspected=True,
        nonpunch_roles_verified=True,
        unreadable_regions=[],
        unresolved_regions=[],
        raster_sha256="e" * 64,
        source_review_artifact_sha256="f" * 64,
        validation_artifact_sha256="9" * 64,
        occurrences=[
            dict(
                event_id="e1",
                source_occurrence_id="punch1",
                date="2021-01-03",
                time="08:00",
                direction="E",
                bbox=[0.1, 0.2, 0.3, 0.4],
                physical_anchor_verified=True,
            )
        ],
    )
    return page, identity, receipt


def test_independent_attestation_exact_keys_and_occurrences():
    page, identity, receipt = fixture()
    assert (
        assess_receipt(page, identity, receipt, {fingerprint(receipt)})["coverage_assessment"]
        == "confirmed"
    )
    assert (
        assess_receipt(page, identity, receipt, set())["coverage_reason"]
        == "receipt_not_independently_approved"
    )
    for field in (
        "source_digest",
        "layout_revision",
        "page_sha",
        "composition_key",
        "projection_key",
        "workspace_revision",
    ):
        stale = dict(identity, **{field: "different"})
        assert (
            assess_receipt(page, stale, receipt, {fingerprint(receipt)})["coverage_reason"]
            == "attestation_binding_mismatch"
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"method": "AI_ok"},
        {"scope": "region"},
        {"review_completed": False},
        {"label_status": "partial_unreadable"},
        {"nonpunch_roles_verified": False},
        {"unresolved_regions": [[0, 0, 1, 1]]},
        {"unreadable_regions": [[0, 0, 1, 1]]},
        {"independent_validation": False},
        {"occurrences": []},
        {"raster_sha256": None},
    ],
)
def test_noncomplete_or_proposal_not_confirmed(changes):
    page, identity, receipt = fixture()
    receipt.update(changes)
    assert (
        assess_receipt(page, identity, receipt, {fingerprint(receipt)})["coverage_assessment"]
        == "unknown"
    )


def test_duplicate_occurrence_and_wrong_value_rejected():
    page, identity, receipt = fixture()
    duplicate = deepcopy(receipt["occurrences"][0])
    receipt["occurrences"].append(duplicate)
    assert (
        assess_receipt(page, identity, receipt, {fingerprint(receipt)})["coverage_assessment"]
        == "unknown"
    )
    receipt["occurrences"] = [dict(duplicate, time="09:00")]
    assert (
        assess_receipt(page, identity, receipt, {fingerprint(receipt)})["coverage_reason"]
        == "whole_page_occurrence_mismatch"
    )


def manual_fixture():
    page, _, _ = fixture()
    meta = {"state": "COMPLETE", "status": "active", "conflict": None}
    page["quality"]["manual_classification"] = meta
    identity = page_binding(LOT, REF, page, "c" * 64, "d" * 64, REV)
    source = dict(
        lot=LOT,
        ref=REF,
        id="s",
        active=1,
        kind="review",
        payload=dict(schema=CLASS_SCHEMA, state="COMPLETE", evidence=evidence_identity(page)),
    )
    row = dict(
        state="READY", delivery_gap=False, delivery_counts={}, manual_classification=meta, events=1
    )
    return page, identity, row, source


def test_explicit_manual_user_attestation_not_just_exposure():
    page, identity, row, source = manual_fixture()
    result = assess_manual_attestation(row, page, identity, [source])
    assert (
        result["coverage_assessment"] == "confirmed"
        and result["coverage_basis_detail"] == "user_attested"
    )
    assert assess_manual_attestation(row, page, identity, [])["coverage_assessment"] == "unknown"
    assert (
        assess_manual_attestation(dict(row, delivery_gap=True), page, identity, [source])[
            "coverage_assessment"
        ]
        == "unknown"
    )
    stale = dict(source, payload=dict(source["payload"], evidence="x"))
    assert (
        assess_manual_attestation(row, page, identity, [stale])["coverage_assessment"] == "unknown"
    )
    assert (
        assess_manual_attestation(row, page, identity, [dict(source, active=0)])[
            "coverage_assessment"
        ]
        == "unknown"
    )


def test_stream_loads_only_attestations_and_preserves_review_guard():
    page, identity, row, source = manual_fixture()
    calls = []

    def load(lot, ref):
        calls.append((lot, ref))
        return page, "c" * 64, "d" * 64, REV, [source]

    rows = [
        (LOT, REF, row),
        (LOT, "s", dict(state="READY", delivery_gap=False, review_status="ok")),
        (LOT, "t", dict(state="EXCLUDED", delivery_gap=False)),
        (LOT, "u", dict(state="CLOSED_WITH_LIMITATIONS", delivery_gap=False)),
    ]
    totals = Counter()
    results = list(stream_assessments(rows, [], load, set(), totals))
    assert calls == [(LOT, REF)]
    assert results[0][3]["state"] == "READY" and results[0][3]["coverage_basis"] == "user_attested"
    assert results[0][3]["independent_coverage_confirmed"] is False
    assert results[1][3]["state"] == "REVIEW_REQUIRED" and results[1][3]["diagnostic_only"]
    assert (
        results[2][3]["state"] == "EXCLUDED" and results[3][3]["state"] == "CLOSED_WITH_LIMITATIONS"
    )
    assert all(not x[3]["operation_authorized"] for x in results)
    assert sum(totals.values()) == 4


def test_receipt_join_and_duplicates_fail_closed():
    page, identity, receipt = fixture()
    load = lambda *_: (page, "c" * 64, "d" * 64, REV, [])
    rows = [(LOT, REF, dict(state="READY", delivery_gap=False))]
    assert (
        list(stream_assessments(rows, [receipt], load, {fingerprint(receipt)}))[0][3]["state"]
        == "READY"
    )
    with pytest.raises(ValueError, match="duplicate_receipt"):
        list(stream_assessments(rows, [receipt, receipt], load, {fingerprint(receipt)}))
    with pytest.raises(ValueError, match="unmatched_receipt"):
        list(stream_assessments([], [receipt], load, {fingerprint(receipt)}))
