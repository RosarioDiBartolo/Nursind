"""Binding and classification of existing residual evidence."""
from core.semantic.delivery_gaps import page_selection
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.page_state import LIMITATIONS, PENDING

CONCRETE_OBLIGATIONS = {"MISSING_EVENT", "MISSING_DAILY_ROW", "DATE_CONFLICT",
                        "DIRECTION_CONFLICT", "EVENT_CONFLICT"}


def selection_evidence(detail, reviewed, previous=None, evidence_changed=False):
    page = detail["page"]
    diagnostics = classify_gaps(page, reviewed=reviewed)
    selected = page_selection(page, diagnostics, reviewed, detail["coverage"])
    gaps = [
        dict(id=gap["gap_id"], type=gap["type"], reason=gap["reason"],
             status=gap["status"], source="semantic_gap",
             revision=gap.get("base_revision"), resolution_origin=gap.get("resolution_origin"),
             disposition_revision=gap.get("manual_confirmation_revision") or gap.get("acceptance_revision"))
        for gap in page["gaps"] if gap["status"] in PENDING | LIMITATIONS
    ]
    previous = previous or {}
    carried = set(previous.get("new_operational_gap_ids", ()))
    old_pending = {(gap["id"], gap.get("revision"), gap["status"], gap.get("reason"))
                   for gap in previous.get("gap_evidence", ())
                   if gap.get("status") in PENDING}
    new = [
        gap["id"] for gap in gaps if gap["id"] in diagnostics
        and diagnostics[gap["id"]][0] in CONCRETE_OBLIGATIONS
        and (gap["id"] in carried or evidence_changed
             and (gap["id"], gap.get("revision"), gap["status"], gap.get("reason")) not in old_pending)
    ]
    selected["new_operational_gap_ids"] = new
    selected["gap_ids"] = list(dict.fromkeys([*selected["gap_ids"], *new]))
    return selected, gaps


def classify_evidence(row, selected, gaps, held):
    """Keep legacy delivery report inputs intact and classify their evidence."""
    identifiers = set(selected.get("gap_ids", ()))
    issues = [
        dict(source="delivery_selection", kind=kind, count=count)
        for kind, count in row.get("delivery_counts", {}).items() if count
    ]
    technical = row.get("projection_technical_failure")
    if technical and not row.get("delivery_counts", {}).get(technical):
        issues.append(dict(source="extraction_inventory", kind=technical, count=1))
    issues.extend(
        dict(source="ai_observation", id=item["input_index"], kind="ai_not_recovered")
        for item in selected.get("unrecovered", ()) if "input_index" in item
    )
    classified = [dict(gap, disposition="operational" if gap["id"] in identifiers and not held
                       else "diagnostic") for gap in gaps]
    classified.extend(dict(issue, disposition="diagnostic" if held else "operational")
                      for issue in issues)
    return classified


def inspector_selection(row, coverage):
    evidence = [item for item in row["gap_evidence"] if item["disposition"] == "operational"]
    ai_ids = {item["id"] for item in evidence if item["source"] == "ai_observation"}
    return dict(
        gap_ids=[item["id"] for item in evidence if item["source"] == "semantic_gap"],
        unrecovered=[item for item in coverage["unrecovered"] if item["input_index"] in ai_ids],
        counts={item["kind"]: item["count"] for item in evidence
                if item["source"] in ("delivery_selection", "extraction_inventory")},
    )
