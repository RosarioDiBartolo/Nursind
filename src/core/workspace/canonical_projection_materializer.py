"""Staged materialization at the existing projection publication boundary.

This module does not write SQLite. Returns a document result whose only change
is the disposable Explorer row payload. The writer must publish it atomically
with the same document projection keys, using the current snapshot revision.
"""

import json
import zlib

from core.workspace.canonical_page_state import materialize_page_state
from core.workspace.page_state_evidence import classify_evidence, selection_evidence
from core.semantic.page_state import functional_state
from core.workspace.page_state_storage import history_context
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
    approved_receipt_digests=frozenset(),
    history_refs=frozenset(),
    history_records=None,
    archived_history=None,
    published_rows=None,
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
    published_rows = published_rows or {}
    rows = []
    for lot, ref, stage, payload, *counts in result["rows"]:
        row = json.loads(payload)
        row.setdefault("ref", ref)
        detail = details.get((lot, ref))
        if isinstance(detail, bytes) and (needs_detail(row) or (lot, ref) in receipts):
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
        old = published_rows.get(ref)
        published = bool(old and row.get("source_sha256")
                         and old.get("source_sha256") == row.get("source_sha256")
                         and old.get("page") == row.get("page"))
        context = history_context(history_records, archived_history, row)
        context["history_protected"] |= ref in history
        row = project_state_row(row, stage, detail, coverage,
                                published_delivery=published, **context)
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


def needs_detail(row):
    return bool(row.get("residual_gaps") or row.get("delivery_counts")
                or row.get("manual_classification"))


def project_state_row(row, stage, detail=None, assessment=None, *, review_evidence=(), **context):
    selected, gaps = {}, []
    if detail is not None and "coverage" in detail:
        reviewed = {row["ref"]} if row.get("manual_reviewed") else set()
        selected, gaps = selection_evidence(detail, reviewed)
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
