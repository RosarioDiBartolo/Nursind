"""Historical review coverage proposals; not an operational admission policy.

A source-only full page review and exact final occurrence reconciliation can
support an explicitly accepted review basis, distinct from independent visual
certification. Provider status/count alone never proves completeness.
"""

from collections import Counter
from datetime import date

from core.integration.observation_contract import normalize_observation
from core.workspace.integrated_review import matches_decision, unresolved_conflict
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import check_box
from core.semantic.models import event_pairing_status
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.page_state import LIMITATIONS

SCOPE_SCHEMA = "nursind.historical_review_scope_attestation.v1"
CONTRACTS = {"period-position-v1", "period-position-v1-category"}


def _hold(reason):
    return dict(
        coverage_assessment="unknown",
        candidate_basis=None,
        review_evidence_reason=reason,
        publication="PROPOSAL_ONLY",
        independent_coverage_confirmed=False,
    )


def _digest(value):
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def _semantic_binding(lot, ref, page, keys, revision):
    rec = page["page_record"]
    ctx = page["integration_context"]
    geo = page["geometry"]
    layout = ctx["spatial_context"]
    if not (
        page["page_ref"] == ref
        and not rec.get("source_mismatch")
        and rec["source_digest"] == ctx["page"]["source_digest"]
        and str(rec["page_no"]) == str(layout["page_no"])
        and fingerprint(layout) == geo["layout_revision"]
        and all(
            _digest(x)
            for x in (rec["source_digest"], geo["layout_revision"], ctx["revision"], *keys)
        )
        and type(revision) is int
    ):
        raise ValueError("review_semantic_binding_mismatch")
    # None rotation is not coerced: this is a source/semantic identity, not a
    # claim that PDF coordinates and current layout coordinates align.
    return dict(
        lot=lot,
        ref=ref,
        source_digest=rec["source_digest"],
        page_no=int(rec["page_no"]),
        layout_revision=geo["layout_revision"],
        rotation_ccw=geo.get("rotation_ccw"),
        integration_revision=ctx["revision"],
        effective_page_sha=fingerprint(page),
        composition_key=keys[0],
        projection_key=keys[1],
        workspace_revision=revision,
    )


def reconcile_complete_ai_review(
    lot,
    ref,
    row,
    detail,
    sources,
    keys,
    revision,
    scope_receipt=None,
    approved_scope_digests=frozenset(),
    *,
    operational=False,
):
    """Strict proposal for AI-accepted basis. Never returns confirmed.

    scope_receipt must be independently approved proof of the ORIGINAL batch
    assignment and successful full-page output, not a self-issued assertion.
    An old parser revision needs separate exact rebind evidence; this adapter
    deliberately holds it instead of guessing equivalence.
    """
    page = detail["page"]
    try:
        binding = _semantic_binding(lot, ref, page, keys, revision)
        active = [
            s
            for s in sources
            if s.get("kind") == "ai"
            and s.get("active") in (True, 1)
            and s.get("lot") == lot
            and s.get("ref") == ref
        ]
        if len(active) != 1:
            return _hold("single_active_ai_source_required")
        payload = active[0]["payload"]
        if payload.get("schema") != "nursind.observations.v2" or len(payload.get("pages", [])) != 1:
            return _hold("unsupported_observation_source")
        reading = payload["pages"][0]
        metadata = reading.get("metadata") or {}
        if (
            reading.get("page_ref") != ref
            or reading.get("source_digest") != binding["source_digest"]
        ):
            return _hold("original_review_source_mismatch")
        integrated = operational and matches_decision(
            scope_receipt, approved_scope_digests, active[0], detail, keys, revision
        )
        if not integrated and reading.get("revision") != binding["integration_revision"]:
            return _hold("historical_review_rebind_required")
        if not (
            reading.get("status") == "ok"
            and (metadata.get("notebook_page") or {}).get("status") == "ok"
            and metadata.get("adapter_errors") == []
            and (metadata.get("document_classification") or {}).get("page_type") == "attendance"
        ):
            return _hold("review_incomplete_or_nonattendance")
        actual_review = page.get("ai_review") or {}
        if (
            actual_review.get("status") != reading["status"]
            or actual_review.get("observations") != reading["observations"]
            or actual_review.get("source") != payload["source"]
        ):
            return _hold("current_review_source_disagrees")
        if operational:
            if (row.get("manual_reviewed") or row.get("manual_classification")
                    or row.get("revision_statuses")
                    or not payload["source"].get("run_id")
                    or any(receipt.get("diagnostic_only") or receipt.get("quarantine")
                           or receipt.get("suspended") or receipt.get("errors")
                           for receipt in (reading, metadata, scope_receipt or {}))
                    or row.get("projection_technical_failure") or row.get("review_status") != "ok"
                    or row.get("source_sha256") != binding["source_digest"]
                    or row.get("page") != binding["page_no"]
                    or len(active) != len(sources)
                    or any(v and k not in {"critical", "review_pending"}
                           for k, v in row["delivery_counts"].items())
                    or any(g.get("status") in LIMITATIONS | {"CONFLICTING"}
                           or g.get("status") == "OPEN" and g["type"] in {
                               "technical_blocker", "manual_review", "ai_review"}
                           for g in page.get("gaps", []))
                    or unresolved_conflict(page, classify_gaps(page), integrated)):
                return _hold("conflicting_review_or_manual_history")
        elif row.get("delivery_gap") is not False or any((row.get("delivery_counts") or {}).values()):
            return _hold("contradictory_current_obligation")
        coverage = detail["coverage"]
        if coverage.get("review_status") != "ok" or any(
            coverage.get(k)
            for k in (
                "not_recovered",
                "represented_inferred_direction",
                "represented_manual_override",
                "dismissed_manual_observations",
            )
        ):
            return _hold("unresolved_or_inferred_review")
        observations = [normalize_observation(o) for o in reading["observations"]]
        originals = [normalize_observation(o) for o in metadata["original_events"]]
        if originals != observations:
            return _hold("normalization_changed_original_observations")
        periods = {o["value"] for o in observations if o["type"] == "period"}
        if operational and (len(periods) > 1 or any(o["type"] not in {"period", "event"}
                                                   for o in observations)):
            return _hold("unresolved_review_observation")
        final = {}
        for e in page["entities"]:
            if e["type"] != "event":
                continue
            if event_pairing_status(e) != "READY":
                return _hold("nonready_event_remains")
            a = event_attributes(e)
            final[e["id"]] = (a["date"], a["time"], a["direction"])
        by_index = {}
        for d in detail["decisions"]:
            if "input_index" in d:
                if d["input_index"] in by_index:
                    return _hold("duplicate_decision_index")
                by_index[d["input_index"]] = d
        mapped = {}
        occurrence_ids = set()
        tuple_boxes = {}
        for index, o in enumerate(observations, 1):
            if o["type"] != "event":
                continue
            full = o.get("date")
            if not full and len(periods) == 1 and o.get("day"):
                full = f"{next(iter(periods))}-{o['day']:02}"
            if not full or not o.get("time") or o.get("direction") not in ("E", "U"):
                return _hold("observation_attributes_incomplete")
            date.fromisoformat(full)
            key = (full, o["time"], o["direction"])
            d = by_index.get(index, {})
            event_id = d.get("entity_id")
            observation_id = d.get("observation_id")
            if (
                d.get("action") not in ("confirmed", "added")
                or d.get("date_method") not in ("ai_period_and_day", "observed_date")
                or not observation_id
                or observation_id in occurrence_ids
                or event_id in mapped
                or final.get(event_id) != key
            ):
                return _hold("occurrence_identity_or_value_unproven")
            bbox = o.get("bbox")
            if bbox is not None:
                check_box(bbox)
            tuple_boxes.setdefault(key, []).append(tuple(bbox) if bbox else None)
            mapped[event_id] = key
            occurrence_ids.add(observation_id)
        for boxes in tuple_boxes.values():
            if len(boxes) > 1 and (None in boxes or len(set(boxes)) != len(boxes)):
                return _hold("duplicate_occurrence_without_distinct_location")
        if (
            not mapped
            or mapped != final
            or row.get("events") != len(final)
            or coverage.get("observed_ai") != len(mapped)
            or coverage.get("represented") != len(mapped)
        ):
            return _hold("review_not_bijective_with_final_occurrences")
        if integrated:
            result = _hold("integrated_review_exact_bijection")
            result.update(candidate_basis="integrated_operational_review", occurrences=len(mapped),
                          scope_receipt_sha=fingerprint(scope_receipt))
            return result
        if not scope_receipt:
            result = _hold("full_page_batch_scope_receipt_missing")
            result.update(
                semantic_reconciliation="exact_bijection", binding=binding, occurrences=len(mapped)
            )
            return result
        if fingerprint(scope_receipt) not in approved_scope_digests:
            return _hold("review_scope_receipt_not_approved")
        if not (
            scope_receipt.get("schema") == SCOPE_SCHEMA
            and scope_receipt.get("scope") == "whole_source_page"
            and scope_receipt.get("contract") in CONTRACTS
            and scope_receipt.get("source_digest") == binding["source_digest"]
            and scope_receipt.get("page_no") == binding["page_no"]
            and scope_receipt.get("page_ref") == ref
            and scope_receipt.get("review_revision") == reading["revision"]
            and scope_receipt.get("run_id") == payload["source"].get("run_id")
            and scope_receipt.get("reading_sha") == fingerprint(reading)
            and _digest(scope_receipt.get("assignment_artifact_sha256"))
            and _digest(scope_receipt.get("response_artifact_sha256"))
            and scope_receipt.get("response_complete") is True
        ):
            return _hold("review_scope_receipt_binding_mismatch")
        # A successful full-page response does not itself say every printed
        # punch was readable. Keep that limitation visible for the user's
        # coverage-policy decision; do not invent a completeness marker.
        if scope_receipt.get("readability_complete") is not True:
            result = _hold("review_readability_unproven")
            result.update(
                semantic_reconciliation="exact_bijection",
                binding=binding,
                occurrences=len(mapped),
                potential_basis="ai_accepted_review",
                requires_user_policy_acceptance=True,
            )
            return result
        return dict(
            coverage_assessment="unknown",
            candidate_basis="ai_accepted_review",
            review_evidence_reason="full_page_review_exact_occurrence_reconciliation",
            readability_explicitly_confirmed=scope_receipt.get("readability_complete") is True,
            requires_user_policy_acceptance=True,
            independent_coverage_confirmed=False,
            publication="PROPOSAL_ONLY",
            binding=binding,
            occurrences=len(mapped),
            scope_receipt_sha=fingerprint(scope_receipt),
        )
    except (KeyError, TypeError, ValueError):
        return _hold("invalid_or_unbound_review_evidence")


def semantic_gold_candidate(selected, baseline, gold):
    """Metadata-only screen; packets must first pass the existing seal validation.

    Unique date/time/direction keys provide one-to-one semantic occurrence
    identity. Source-only gold must still contain original PDF bboxes for every
    event (not current layout boxes). No coordinate transform or OCR is implied.
    """
    from core.punch_coverage.benchmarks.metrics import event_key

    try:
        if not (
            selected["sample_id"] == baseline["sample_id"] == gold["sample_id"]
            and selected["source_digest"] == baseline["source_digest"] == gold["source_digest"]
            and selected["layout_revision"]
            == baseline["layout_revision"]
            == gold["layout_revision"]
            and selected["page_no"] == gold["page_no"]
            and baseline["status"] == "FROZEN"
        ):
            return _hold("gold_identity_or_baseline_mismatch")
        if (
            gold["label_status"] not in ("complete_readable", "nonattendance_confirmed")
            or gold["unreadable_regions"]
        ):
            return _hold("gold_partial_or_unknown")
        if not all(
            _digest(gold.get(k))
            for k in ("raster_sha256", "annotation_sha256", "render_receipt_sha256")
        ):
            return _hold("gold_source_receipt_identity_missing")
        if gold.get("coordinate_frame") != "pdf_render_normalized_top_left":
            return _hold("gold_source_frame_unproven")
        effective = baseline["stages"]["effective"]
        if effective["unresolved_events"]:
            return _hold("unresolved_effective_occurrence")
        expected = Counter(event_key(e) for e in gold["events"])
        actual = Counter(event_key(e) for e in effective["events"])
        if expected != actual:
            return _hold("gold_tuple_or_marker_mismatch")
        if gold["label_status"] == "nonattendance_confirmed":
            return _hold("documentary_exclusion_evidence_not_attendance_coverage")
        if any(n != 1 for n in expected.values()):
            return _hold("duplicate_tuple_needs_physical_attribution")
        boxes = []
        for e in gold["events"]:
            if e.get("bbox") is None:
                return _hold("gold_occurrence_bbox_missing")
            boxes.append(check_box(e["bbox"]))
        if len(set(boxes)) != len(boxes):
            return _hold("duplicate_physical_bbox")
        ids = [e["id"] for e in effective["events"]]
        if len(set(ids)) != len(ids) or not all(ids):
            return _hold("duplicate_or_missing_final_identity")
        return dict(
            coverage_assessment="unknown",
            candidate_basis="historical_semantic_gold",
            review_evidence_reason="sealed_unique_multiset_candidate",
            events=len(ids),
            rotation_metadata_missing=selected.get("rotation_ccw") is None,
            publication="PROPOSAL_ONLY",
            independent_coverage_confirmed=False,
        )
    except (KeyError, TypeError, ValueError):
        return _hold("invalid_gold_evidence")


def reconcile_semantic_gold(
    selected,
    baseline,
    gold,
    current_frozen,
    row,
    detail,
    keys,
    revision,
    *,
    approved_gold_artifact=False,
):
    """Source-specific candidate for accepted semantic coverage, no spatial inference.

    current_frozen must be generated from the exact read snapshot through
    freeze_predictions; never provided by an API request. It is the same
    source/inventory/entity/READY digest contract as the sealed baseline.
    """
    result = semantic_gold_candidate(selected, baseline, gold)
    if not result.get("candidate_basis"):
        return result
    if not approved_gold_artifact:
        return _hold("gold_artifact_not_independently_approved")
    if any(
        current_frozen.get(k) != baseline.get(k)
        for k in (
            "sample_id",
            "source_digest",
            "layout_revision",
            "parser",
            "stages",
            "source_digest_set",
            "ready_projection_digest",
        )
    ):
        return _hold("gold_current_baseline_mismatch")
    try:
        binding = _semantic_binding(
            selected["lot"], selected["ref"], detail["page"], keys, revision
        )
        if (
            binding["source_digest"] != selected["source_digest"]
            or binding["layout_revision"] != selected["layout_revision"]
        ):
            return _hold("gold_current_source_layout_mismatch")
        if row.get("state") not in ("READY", "REVIEW_REQUIRED"):
            return _hold("documentary_or_limitation_decision_preserved")
        if row.get("delivery_gap") is not False or any((row.get("delivery_counts") or {}).values()):
            return _hold("contradictory_current_obligation")
        if row.get("events") != result["events"]:
            return _hold("current_event_count_mismatch")
        result.update(
            binding=binding,
            candidate_basis="historical_semantic_attested",
            review_evidence_reason="sealed_unique_semantic_occurrences_current_bound",
            requires_user_policy_acceptance=True,
            spatial_mapping_verified=False,
            source_annotation_independent=True,
        )
        return result
    except (KeyError, TypeError, ValueError):
        return _hold("invalid_or_unbound_gold_current_projection")
