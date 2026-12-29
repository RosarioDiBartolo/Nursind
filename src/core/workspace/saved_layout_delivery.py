"""Verify an existing delivery across restoration of a missing CID context."""
from core.integration.catalog import decoded_frame
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import geometry
from core.workspace.canonical_page_state import sealed_projection_row
from core.workspace.canonical_projection_materializer import publication_binding
from core.workspace.preactivation_delivery import legacy_delivery_state


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def check_aliases(expected_refs, rows):
    """Require one proved binding for every known alias of a physical page."""
    refs = {r["ref"] for r in rows}
    _require(rows and len(rows) == len(refs) and refs == set(expected_refs)
             and len({tuple(r["published_delivery_binding"]) for r in rows}) == 1,
             "ambiguous_delivery_aliases")


def prior_delivery(*, archived_row, archived_page, archived_ready, current_row,
                   current_page, current_ready, candidate_page, raw):
    """Return a bound previous row only for an identical, already delivered page.

    The caller reads the archive independently and checks the PDF and entire
    alias group before publication. The canonical materializer still decides
    the next state and must reject any new operational gap.
    """
    _require(legacy_delivery_state(archived_row) == "READY"
             and current_row.get("page_state") == "READY"
             and current_row.get("page_state_reason") == "published_delivery"
             and current_row.get("published_delivery") is True
             and current_row.get("published_delivery_binding") is None
             and current_row.get("coverage_basis") == "unknown"
             and not any(current_row.get(k) for k in (
                 "independent_coverage_confirmed", "manual_reviewed", "review_history_present",
                 "diagnostic_only", "review_evidence", "manual_classification"))
             and sealed_projection_row(current_row, "effective") == archived_row,
             "delivery_origin_changed")
    _require(archived_ready and archived_ready == current_ready
             and fingerprint(archived_page) == fingerprint(current_page),
             "delivery_preimage_changed")
    record = archived_page["page_record"]
    number = int(record["page_no"])
    ref = archived_page["page_ref"]
    _require(ref == archived_row["ref"] == record["page_ref"]
             and number == archived_row["page"]
             and record["source_digest"] == archived_row["source_sha256"]
             and archived_page["geometry"] == geometry({})
             and "spatial_context" not in archived_page["integration_context"],
             "delivery_identity_changed")
    physical = [p for p in raw["layout"]["pages"] if p.get("page_no") == number]
    _require(len(physical) == 1, "ambiguous_layout_page")
    frame = decoded_frame(raw, physical[0], record, archived_page["diagnostics"])
    _require(frame is not None, "unverified_saved_frame")
    expected = dict(archived_page, geometry=geometry(frame), integration_context=dict(
        archived_page["integration_context"], spatial_context=frame))
    _require(fingerprint(candidate_page) == fingerprint(expected), "non_metadata_delta")
    binding = publication_binding(archived_row, {"page": expected})
    _require(binding is not None, "unbound_delivery")
    return dict(current_row, published_delivery_binding=binding)
