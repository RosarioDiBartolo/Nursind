"""Staged materialization at the existing projection publication boundary.

This module does not write SQLite. Returns a document result whose only change
is the disposable Explorer row payload. The writer must publish it atomically
with the same document projection keys, using the current snapshot revision.
"""

import json
import zlib

from core.workspace.canonical_page_state import materialize_page_state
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
    details = {
        (lot, ref): json.loads(zlib.decompress(payload))["page"]
        for lot, ref, payload in result.get("details", [])
    }
    rows = []
    for lot, ref, stage, payload, *counts in result["rows"]:
        row = json.loads(payload)
        coverage = None
        page = details.get((lot, ref))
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
        fields = materialize_page_state(row, stage, coverage, history_protected=ref in history)
        rows.append(
            (
                lot,
                ref,
                stage,
                json.dumps({**row, **fields}, ensure_ascii=False, separators=(",", ":")),
                *counts,
            )
        )
    return {**result, "rows": rows}
