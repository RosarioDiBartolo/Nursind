import copy
import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.historical_review_coverage import (
    SCOPE_SCHEMA,
    reconcile_complete_ai_review,
    semantic_gold_candidate,
    reconcile_semantic_gold,
)
from test_coverage_assessment_shadow import fixture, LOT, REF, REV


def ai_fixture():
    page, _, _ = fixture()
    layout = page["integration_context"]["spatial_context"]
    layout.pop("rotation_ccw")
    page["geometry"].update(rotation_ccw=None, layout_revision=fingerprint(layout))
    observations = [
        dict(type="period", value="2021-01"),
        dict(
            type="event", time="08:00", day=3, direction="E", date=None, bbox=[0.1, 0.2, 0.3, 0.4]
        ),
    ]
    source = dict(type="ai", model="model", run_id="run")
    reading = dict(
        page_ref=REF,
        revision=page["integration_context"]["revision"],
        source_digest="a" * 64,
        status="ok",
        observations=observations,
        metadata=dict(
            notebook_page={"status": "ok"},
            adapter_errors=[],
            document_classification={"page_type": "attendance"},
            original_events=copy.deepcopy(observations),
        ),
    )
    page["ai_review"] = dict(source=source, status="ok", observations=observations)
    payload = dict(schema="nursind.observations.v2", source=source, pages=[reading])
    sources = [dict(id="s", lot=LOT, ref=REF, kind="ai", active=1, payload=payload)]
    row = dict(state="REVIEW_REQUIRED", delivery_gap=False, delivery_counts={}, events=1)
    detail = dict(
        page=page,
        coverage=dict(review_status="ok", observed_ai=1, represented=1, not_recovered=0),
        decisions=[
            dict(
                input_index=2,
                action="confirmed",
                date_method="ai_period_and_day",
                entity_id="e1",
                observation_id="ob1",
            )
        ],
    )
    scope = dict(
        schema=SCOPE_SCHEMA,
        scope="whole_source_page",
        contract="period-position-v1",
        source_digest="a" * 64,
        page_no=1,
        page_ref=REF,
        review_revision=reading["revision"],
        run_id="run",
        reading_sha=fingerprint(reading),
        assignment_artifact_sha256="e" * 64,
        response_artifact_sha256="f" * 64,
        response_complete=True,
    )
    return row, detail, sources, scope


def call(row, detail, sources, scope=None, approved=frozenset()):
    return reconcile_complete_ai_review(
        LOT, REF, row, detail, sources, ("c" * 64, "d" * 64), REV, scope, approved
    )


def test_ai_exact_bijection_only_proposal_with_approved_full_scope():
    row, detail, sources, scope = ai_fixture()
    missing = call(row, detail, sources)
    assert missing["semantic_reconciliation"] == "exact_bijection"
    assert missing["review_evidence_reason"] == "full_page_batch_scope_receipt_missing"
    assert missing["candidate_basis"] is None
    unproven = call(row, detail, sources, scope, {fingerprint(scope)})
    assert unproven["review_evidence_reason"] == "review_readability_unproven"
    scope["readability_complete"] = True
    proposal = call(row, detail, sources, scope, {fingerprint(scope)})
    assert proposal["candidate_basis"] == "ai_accepted_review"
    assert proposal["coverage_assessment"] == "unknown"
    assert (
        not proposal["independent_coverage_confirmed"]
        and proposal["readability_explicitly_confirmed"]
    )
    assert (
        call(row, detail, sources, scope)["review_evidence_reason"]
        == "review_scope_receipt_not_approved"
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "stale_revision",
        "partial",
        "missing_final",
        "duplicate_decision",
        "inferred_direction",
        "gap",
    ],
)
def test_ai_negative_controls(mutation):
    row, detail, sources, scope = ai_fixture()
    if mutation == "stale_revision":
        sources[0]["payload"]["pages"][0]["revision"] = "z" * 64
    elif mutation == "partial":
        sources[0]["payload"]["pages"][0]["status"] = "partial"
    elif mutation == "missing_final":
        detail["page"]["entities"] = []
    elif mutation == "duplicate_decision":
        detail["decisions"] *= 2
    elif mutation == "inferred_direction":
        detail["coverage"]["represented_inferred_direction"] = 1
    elif mutation == "gap":
        row["delivery_gap"] = True
    assert call(row, detail, sources, scope, {fingerprint(scope)})["candidate_basis"] is None


def gold_fixture():
    row, detail, _, _ = ai_fixture()
    layout = detail["page"]["geometry"]["layout_revision"]
    selected = dict(
        sample_id="sample",
        lot=LOT,
        ref=REF,
        source_digest="a" * 64,
        page_no=1,
        layout_revision=layout,
        rotation_ccw=None,
    )
    baseline = dict(
        sample_id="sample",
        source_digest="a" * 64,
        layout_revision=layout,
        status="FROZEN",
        parser="x",
        source_digest_set="source_hash",
        ready_projection_digest="ready_hash",
        stages={
            "effective": {
                "unresolved_events": 0,
                "events": [dict(id="e1", date="2021-01-03", time="08:00", direction="E")],
            }
        },
    )
    gold = dict(
        sample_id="sample",
        source_digest="a" * 64,
        layout_revision=layout,
        page_no=1,
        label_status="complete_readable",
        unreadable_regions=[],
        coordinate_frame="pdf_render_normalized_top_left",
        raster_sha256="e" * 64,
        annotation_sha256="f" * 64,
        render_receipt_sha256="9" * 64,
        events=[dict(date="2021-01-03", time="08:00", direction="E", bbox=[0.1, 0.2, 0.3, 0.4])],
    )
    return selected, baseline, gold, row, detail


def test_unique_semantic_gold_does_not_require_layout_rotation():
    selected, baseline, gold, row, detail = gold_fixture()
    assert (
        semantic_gold_candidate(selected, baseline, gold)["candidate_basis"]
        == "historical_semantic_gold"
    )
    result = reconcile_semantic_gold(
        selected,
        baseline,
        gold,
        baseline,
        row,
        detail,
        ("c" * 64, "d" * 64),
        REV,
        approved_gold_artifact=True,
    )
    assert result["candidate_basis"] == "historical_semantic_attested"
    assert not result["spatial_mapping_verified"] and result["source_annotation_independent"]
    assert result["coverage_assessment"] == "unknown"


@pytest.mark.parametrize(
    "mutation",
    ["missing_bbox", "duplicate_tuple", "partial", "extra", "documentary", "stale", "obligation"],
)
def test_gold_semantic_negative_controls(mutation):
    selected, baseline, gold, row, detail = gold_fixture()
    current = copy.deepcopy(baseline)
    if mutation == "missing_bbox":
        gold["events"][0]["bbox"] = None
    elif mutation == "duplicate_tuple":
        gold["events"].append(dict(gold["events"][0], bbox=[0.4, 0.4, 0.5, 0.5]))
        baseline["stages"]["effective"]["events"].append(
            dict(baseline["stages"]["effective"]["events"][0], id="e2")
        )
        current = copy.deepcopy(baseline)
    elif mutation == "partial":
        gold["label_status"] = "partial_unreadable"
    elif mutation == "extra":
        baseline["stages"]["effective"]["events"].append(
            dict(id="e2", date="2021-01-03", time="09:00", direction="U")
        )
    elif mutation == "documentary":
        gold["label_status"] = "nonattendance_confirmed"
        gold["events"] = []
        baseline["stages"]["effective"]["events"] = []
    elif mutation == "stale":
        current["ready_projection_digest"] = "changed"
    elif mutation == "obligation":
        row["delivery_gap"] = True
    assert (
        reconcile_semantic_gold(
            selected,
            baseline,
            gold,
            current,
            row,
            detail,
            ("c" * 64, "d" * 64),
            REV,
            approved_gold_artifact=True,
        )["candidate_basis"]
        is None
    )
