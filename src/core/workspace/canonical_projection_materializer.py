"""Materialization at the existing projection publication boundary.

This module does not write SQLite. Returns a document result whose only change
is the disposable Explorer row payload. The writer must publish it atomically
with the same document projection keys, using the current snapshot revision.
"""

import json
import zlib

from core.workspace.canonical_page_state import (
    apply_geometry_review, geometry_review_candidate, materialize_page_state, stored_page_state,
)
from core.workspace.page_state_evidence import classify_evidence, selection_evidence
from core.semantic.page_state import functional_state
from core.workspace.page_state_storage import history_context
from core.workspace.historical_review_coverage import reconcile_complete_ai_review
from core.workspace.documentary_page_coverage import assess_documentary_page
from core.workspace.coverage_assessment_shadow import (
    assess_manual_attestation,
    assess_receipt,
    page_binding,
)


def document_state_rows(
    result,
    sources,
    keys,
    revision,
    *,
    approved_receipts=None,
    documentary_receipts=None,
    review_scope=None,
    approved_receipt_digests=frozenset(),
    history_refs=frozenset(),
    history_records=None,
    archived_history=None,
    previous_rows=None,
    previous_details=None,
    changed_details=None,
):
    """Verified receipt lookup uses (lot, ref); no evidence is granted on absence.

    keys are the exact composition/projection keys of this projection input.
    For a preview, keys=None deliberately prevents coverage transfer from an
    unrelated profile. history_refs includes any exactly identified inactive or
    detached review exposure; sources must include the complete current history.
    """
    sources = list(sources)
    receipts = approved_receipts or {}
    history = set(history_refs)
    history.update(s["ref"] for s in sources if s.get("kind") in ("ai", "review"))
    sources_by_ref = {}
    for source in sources:
        sources_by_ref.setdefault(source["ref"], []).append(source)
    details = {(lot, ref): payload for lot, ref, payload in result.get("details", [])}
    history_records = history_records or {}
    archived_history = archived_history or {}
    previous_rows = previous_rows or {}
    previous_details = previous_details or {}
    changed_details = changed_details if changed_details is not None else set(previous_details)
    rows = []
    for lot, ref, stage, payload, *counts in result["rows"]:
        row = json.loads(payload)
        if "page_state_policy" in row:
            # Scoped proof writers can retain validated sibling rows verbatim.
            stored_page_state(row, stage)
            rows.append((lot, ref, stage, payload, *counts))
            continue
        row.setdefault("ref", ref)
        blob = details.get((lot, ref)) if stage == "effective" else None
        old = previous_rows.get(ref) if stage == "effective" else None
        local = sources_by_ref.get(ref, [])
        proof = None
        if (review_scope and stage == "effective" and keys and len(local) == 1
                and local[0].get("kind") == "ai" and local[0].get("active")
                and local[0].get("id") and row.get("review_status") == "ok"):
            proof = review_scope(local[0]["id"])
        changed = ref in changed_details
        detail = blob
        documentary = (documentary_receipts or {}).get((lot, ref))
        if isinstance(detail, bytes) and (proof or documentary or needs_detail(row) or (lot, ref) in receipts
                                         or changed and old and (old.get("published_delivery")
                                                                 or old.get("published_delivery_binding"))):
            detail = json.loads(zlib.decompress(detail))
        elif isinstance(detail, bytes):
            detail = None
        coverage = None
        page = detail["page"] if detail is not None else None
        if stage == "effective" and page is not None and keys is not None:
            receipt = receipts.get((lot, ref))
            manual = row.get("manual_classification") or {}
            if receipt is not None or (
                manual.get("status") == "active"
                and manual.get("state") in ("COMPLETE", "EMPTY_VALID")
            ):
                try:
                    identity = page_binding(lot, ref, page, *keys, revision)
                    if receipt is not None:
                        coverage = assess_receipt(page, identity, receipt, approved_receipt_digests)
                        if coverage["coverage_assessment"] == "confirmed":
                            coverage["coverage_basis_detail"] = "independent_whole_page"
                    else:
                        coverage = assess_manual_attestation(
                            row, page, identity, sources_by_ref.get(ref, [])
                        )
                except (KeyError, TypeError, ValueError):
                    coverage = {
                        "coverage_assessment": "unknown",
                        "coverage_reason": "unbound_source_layout_projection",
                    }
            if documentary and not receipt:
                verified = assess_documentary_page(documentary, lot, ref, page, keys, row)
                if verified:
                    coverage = verified
        previous = old.get("published_delivery_binding") if old else None
        if changed:
            binding = publication_binding(row, detail)
            if old and old.get("published_delivery") and previous is None and ref in previous_details:
                previous = publication_binding(old, json.loads(zlib.decompress(previous_details[ref])))
            published = binding is not None and binding == previous
        else:
            binding = previous
            published = bool(old and (old.get("published_delivery") or previous))
        if (coverage or {}).get("withdraw_publication"):
            published = False
        context = history_context(history_records, archived_history, row)
        if (proof and page and not (coverage or {}).get("withdraw_publication")
                and not history_records.get(None)
                and ref not in archived_history
                and history_records.get(ref) == [{"id": local[0]["id"], "source": "ai"}]):
            receipt, digest = proof
            review = reconcile_complete_ai_review(
                lot, ref, row, detail, local, keys, revision, receipt, {digest}, operational=True)
            if review.get("candidate_basis") == "ai_accepted_review":
                context["ai_review_receipt_sha"] = review["scope_receipt_sha"]
        context["history_protected"] |= ref in history
        row = project_state_row(row, stage, detail, coverage,
                                published_delivery=published, previous_row=old,
                                evidence_changed=changed, **context)
        if published and binding is not None:
            row["published_delivery_binding"] = binding
        if old and old.get("geometry_gap_ids") and geometry_review_candidate(row):
            ids = old["geometry_gap_ids"]
            if changed:
                # The previous sidecar describes the old Effective, never the pending write.
                ids = _remaining_geometry_ids(page, ids)
            row = apply_geometry_review(row, ids)
        rows.append(
            (
                lot,
                ref,
                stage,
                json.dumps(row, ensure_ascii=False, separators=(",", ":")),
                *counts,
            )
        )
    return {**result, "rows": rows}


def _remaining_geometry_ids(page, scoped_ids):
    """Recheck only the admitted regions on this bound page, without running OCR."""
    from core.workspace.expected_punch_gaps import assess_page, materialize

    assessment = assess_page(page, page["page_record"]["source_digest"],
                             page["geometry"]["layout_revision"])
    if assessment["status"] != "SHADOW":
        # A detector hold does not settle a previously open obligation.
        return scoped_ids
    active = {gap["gap_id"] for gap in materialize(page, assessment)}
    return [ident for ident in scoped_ids if ident in active]


def needs_detail(row):
    return bool(row.get("residual_gaps") or row.get("delivery_counts")
                or row.get("manual_classification") or row.get("state") == "CLOSED_WITH_LIMITATIONS")


def publication_binding(row, detail):
    if detail is None:
        return None
    page = detail["page"]
    record = page.get("page_record", {})
    geometry = page.get("geometry", {})
    source = record.get("source_digest")
    layout = geometry.get("layout_revision")
    number = row.get("page")
    if (source and layout and number and source == row.get("source_sha256")
            and not record.get("source_mismatch") and str(number) == str(record.get("page_no"))):
        return [source, number, layout, geometry.get("rotation_ccw")]
    return None


def project_state_row(row, stage, detail=None, assessment=None, *, review_evidence=(),
                      previous_row=None, evidence_changed=False, **context):
    selected, gaps = {}, []
    if detail is not None and "coverage" in detail:
        reviewed = {row["ref"]} if row.get("manual_reviewed") else set()
        selected, gaps = selection_evidence(detail, reviewed, previous_row, evidence_changed)
        if selected["new_operational_gap_ids"]:
            row["new_operational_gap_ids"] = selected["new_operational_gap_ids"]
        row["selection_evidence_bound"] = selected["counts"] == row.get("delivery_counts")
        row["selected_gap_ids"] = selected["gap_ids"]
        row["closure_evidence_bound"] = functional_state(detail["page"]) == "CLOSED_WITH_LIMITATIONS"
        if (row["closure_evidence_bound"] and not row.get("manual_reviewed")
                and any(gap["status"] == "MANUAL_CLOSED" for gap in gaps)):
            row["legacy_selection_basis"] = "page_checkbox_unset_manual_gap_replayed"
    fields = materialize_page_state(row, stage, assessment, **context)
    held = (fields["review_history_present"]
            or fields["page_state"] in ("CLOSED_WITH_LIMITATIONS", "EXCLUDED"))
    evidence = classify_evidence(row, selected, gaps, held)
    return {**row, **fields, "gap_evidence": evidence, "review_evidence": list(review_evidence),
            "state": fields["page_state"]}
