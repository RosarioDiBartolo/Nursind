from collections import Counter
from copy import deepcopy

import pytest

from core.pipeline.fingerprints import fingerprint
from core.semantic.page_classification import SCHEMA as CLASS_SCHEMA, evidence_identity
from core.workspace.coverage_assessment_shadow import (
    SCHEMA,
    assess_manual_attestation,
    assess_receipt,
    page_binding,
    stream_assessments,
)

LOT, REF, REV = "Blocco 1/L/artifacts", "r", 9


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
