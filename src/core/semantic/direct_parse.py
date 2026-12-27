"""Adapt structural rows to the same semantic contract as historical publications."""

from collections import defaultdict

from core.events.extraction.selective_pages import is_complete_page, retained_page
from core.events.extraction.service import _process_one_document
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS
from core.integration.catalog import catalogue_records
from core.semantic.parsing import convert_views
from core.semantic.source import parser_work


REVIEW_DECISIONS = {
    "error_missing_year_month", "error_day_weekday_mismatch", "error_invalid_event",
    "error_unresolved_movements", "error_unrecognized_page",
}


class StructuralParseError(ValueError):
    """A safe, specific reason for an unusable document checkpoint."""


def columns(row, names):
    # Preserve the string-valued fields used in existing anchor fingerprints.
    return {key: "" if row.get(key) is None else str(row[key]) for key in names}


def complete(page):
    row = page["page_record"]
    return is_complete_page(
        dict(row, quality_state=page["quality"].get("documentary_state", row["quality_state"]))
    )


class PreviousDocument:
    def __init__(self, doc, digest):
        self.doc = doc
        self.digest = digest
        self.kept = {}

    def for_document(self, key, digest):
        retained, origins = {}, {}
        if digest != self.digest or key != self.doc["document_id"]:
            return retained, origins
        for page in self.doc["pages"]:
            row = columns(page["page_record"], PAGE_COLUMNS)
            row["quality_state"] = page["quality"].get("documentary_state", row["quality_state"])
            if not complete(page):
                continue
            ref = page["page_ref"]
            run = page["page_record"].get("parser_run", {})
            if not run.get("run_id") or not run.get("parser_fingerprint"):
                raise ValueError("Missing retained parser provenance")
            events = page["integration_context"]["protected_events"]
            retained[int(row["page_no"])] = retained_page(row, dict(page["diagnostics"]), events)
            origins[ref] = run["run_id"]
            self.kept[ref] = page
        return retained, origins

    def restore(self, doc, order, offset):
        for i, page in enumerate(doc["pages"]):
            original = self.kept.get(page["page_ref"])
            if original:
                original["page_record"]["_semantic_order"] = offset + i
                for entity in original["entities"]:
                    if entity["type"] == "event":
                        value = entity["value"]
                        value["_semantic_order"] = order[value["event_id"]]
                doc["pages"][i] = original


def parse_one(root, row, run, index, previous=None, namespace=None, recovery=None, approved_replay=None):
    if approved_replay is not None and (previous is None or getattr(previous, "previous_entities", None) is None):
        raise StructuralParseError("approved_replay_requires_compatibility_preimages")
    checkpoints = parser_work(root) / ".page_checkpoints"
    if namespace:
        checkpoints = checkpoints / "selective" / namespace
    corrected = None
    if recovery:
        from core.events.extraction.source_context import load_manifest_document
        from core.events.extraction.ocr_recovery_overlay import apply_overlay
        payload = load_manifest_document(row, input_dir=str(root / 'documents'))
        if payload is None:
            raise StructuralParseError('missing_recovery_source')
        corrected = apply_overlay(payload, recovery, source_doc=row['doc_json'])
    result, events, pages, _, _ = _process_one_document(
        row,
        input_dir=str(root / "documents"),
        max_unmatched_examples_per_file=run["config"]["max_unmatched_examples_per_file"],
        checkpoint_dir=checkpoints,
        previous_publication=previous,
        approved_replay=approved_replay,
        **({"payload_override": corrected} if corrected is not None else {}),
    )
    if result["status"] != "ok":
        raise StructuralParseError(result.get("error_code") or "parser_document_failed")
    if not pages:
        raise StructuralParseError("missing_parsed_pages")
    for page in pages:
        if not page.get("_evidence", {}).get("layout_revision"):
            raise StructuralParseError("missing_page_layout")
        decision = page["decision"]
        if decision.startswith("error_") and decision not in REVIEW_DECISIONS:
            raise StructuralParseError(decision)
    records = {p["page_ref"]: columns(p, PAGE_COLUMNS) for p in pages}
    if len(records) != len(pages):
        raise StructuralParseError("duplicate_page_identity")
    evidence = (dict(p.get("_evidence", {}), page_ref=p["page_ref"]) for p in pages)
    grouped, order = defaultdict(list), {}
    # Leave space for local ordinals without renumbering subsequent documents.
    offset = index << 32
    for ordinal, raw in enumerate(events):
        event = columns(raw, EVENT_COLUMNS)
        ref = f"{event['source_doc_json']}#p{event['source_page_no']}"
        if (
            ref not in records
            or records[ref]["source_file_id"] != event["source_file_id"]
            or not event["event_id"]
            or event["event_id"] in order
        ):
            raise StructuralParseError("inconsistent_event_identity")
        grouped[ref].append(event)
        order[event["event_id"]] = offset + ordinal
    views = catalogue_records(root, run, records, grouped, evidence,
                              **({"document_payload": corrected} if corrected is not None else {}))
    (doc,) = convert_views(views, order, offset)
    if previous and previous.digest == result["_input_fingerprint"]:
        previous.restore(doc, order, offset)
    if approved_replay is not None:
        from core.tools.approved_clipped_day_lane_replay import retain_approved_preimages
        original = {p["page_ref"]:p for p in previous.previous_entities["pages"]}
        approved = {p["ref"]:p for p in approved_replay.pages.values()}
        for i,p in enumerate(doc["pages"]):
            ref=p["page_ref"]
            if ref in approved:
                if hasattr(approved_replay,"attach_evidence"):
                    p=approved_replay.attach_evidence(p)
                doc["pages"][i]=retain_approved_preimages(original[ref],p,approved[ref])
    return doc, result["_input_fingerprint"]
