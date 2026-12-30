"""Replay trusted documentary checks only against the exact published page."""
import json

from core.pipeline.fingerprints import fingerprint
from core.workspace.coverage_assessment_shadow import _digest, _ready_occurrences

SCHEMA = "nursind.documentary_page_coverage.v1"
HOLD_SCOPE = "documented_occurrence_discrepancy"


def _hold_reason(receipt, page, ready):
    issue = receipt.get("issue")
    if not isinstance(issue, dict) or not _digest(issue.get("evidence_sha256")):
        return None
    reason = issue.get("reason")
    if reason in ("single_printed_exit_conflict", "incomplete_printed_clock"):
        from core.workspace.documentary_unresolved import unresolved_reason
        return unresolved_reason(receipt, page, ready)
    if reason == "printed_repetition_shortfall":
        literal = issue.get("literal")
        boxes = issue.get("boxes")
        ids = issue.get("position_ids")
        if (not isinstance(ids, list) or len(ids) != 2 or not all(_digest(i) for i in ids)
                or ids[0] == ids[1]):
            return None
        if (not isinstance(literal, list) or len(literal) != 3
                or not isinstance(boxes, list) or len(boxes) != 2
                or sum(list(v) == literal for v in ready.values()) != 1):
            return None
        keys = issue.get("position_keys")
        if not isinstance(keys, list) or len(keys) != 2:
            return None
        for key, ident in zip(keys, ids):
            if (not isinstance(key, list) or len(key) != 5
                    or key[:2] != [receipt["source_digest"], receipt["page_no"]]
                    or not isinstance(key[2], str) or not key[2]
                    or not all(type(v) is int for v in key[3:])
                    or not 0 <= key[3] < key[4] or fingerprint(key) != ident):
                return None
        if not (keys[0][4] < keys[1][3] or keys[1][4] < keys[0][3]):
            return None
        for box in boxes:
            if (not isinstance(box, list) or len(box) != 4
                    or not all(type(v) in (float, int) for v in box)
                    or not (0 <= box[0] < box[2] <= 1 and 0 <= box[1] < box[3] <= 1)):
                return None
        a, b = boxes
        if a[2] <= b[0] or b[2] <= a[0] or a[3] <= b[1] or b[3] <= a[1]:
            return reason
    if reason == "printed_clock_mismatch":
        prior = ready.get(issue.get("entity_id"))
        if (prior and list(prior) == issue.get("observed")
                and isinstance(issue.get("printed_time"), str)
                and issue["printed_time"] and issue["printed_time"] != prior[1]):
            return reason
    if reason == "unverified_period_anchor":
        evidence = page["integration_context"].get("period_evidence") or {}
        period = issue.get("period")
        if (ready and evidence.get("source") == "text" and evidence.get("anchors")
                and fingerprint(evidence) == issue.get("period_evidence_sha")
                and all(dt[:7] == period for dt, _, _ in ready.values())):
            return reason
    return None


def _prefix(lot, doc):
    return SCHEMA + ":" + fingerprint([lot, doc]) + ":"


def receipt_key(lot, ref):
    return _prefix(lot, ref.rpartition("#p")[0]) + fingerprint(ref)


def bind_documentary_receipt(db, receipt, approved_digests):
    """Keep the original inventory and its independent approval together."""
    digest = fingerprint(receipt)
    if receipt.get("schema") != SCHEMA or digest not in approved_digests:
        raise ValueError("unapproved_documentary_receipt")
    key = receipt_key(receipt["lot"], receipt["ref"])
    envelope = json.dumps(dict(receipt=receipt, approved_sha=digest), sort_keys=True)
    db.execute("INSERT INTO metadata(key,value) VALUES(?,?)", (key, envelope))


def document_receipts(db, lot, doc):
    result = {}
    for key, value in db.execute("SELECT key,value FROM metadata WHERE key GLOB ?",
                                 (_prefix(lot, doc) + "*",)):
        envelope = json.loads(value)
        receipt = envelope["receipt"]
        ref = receipt["ref"]
        if (fingerprint(receipt) != envelope["approved_sha"] or receipt["lot"] != lot
                or key != receipt_key(lot, ref)):
            raise ValueError("documentary_receipt_integrity")
        result[lot, ref] = receipt
    return result


def _proved_copy(entity, page, ready, approved):
    """Only a named, excluded parser copy whose surviving occurrence is ready."""
    if (not entity.get("excluded") or entity.get("provenance", {}).get("origin") != "parser"
            or not isinstance(approved, dict)):
        return False
    proof = entity.get("attribute_provenance", {}).get("excluded", {})
    if proof.get("origin") != "documentary_verified":
        return False
    for rev in page.get("entity_revisions", []):
        if (rev.get("revision_id") == proof.get("revision_id")
                and rev.get("target_id") == entity["id"]
                and rev.get("correction_schema") == "nursind.documentary_correction.v1"
                and rev.get("status") == "active" and rev.get("action") == "DELETE"
                and rev.get("source_digest") == page["page_record"]["source_digest"]
                and rev.get("source_origin") == "documentary_verified"
                and _digest(rev.get("receipt_sha"))
                and approved.get(entity["id"]) == rev["receipt_sha"]
                and isinstance(rev.get("keeper_id"), str) and rev["keeper_id"] in ready
                and list(ready.values()).count(ready[rev["keeper_id"]]) == 1
                and isinstance(rev.get("pdf_anchor"), dict)
                and rev.get("effective_entity_id") == entity["id"]
                and rev.get("page_ref") == page["page_ref"]
                and rev.get("keeper_id") != entity["id"]
                and list(ready[rev["keeper_id"]]) == rev.get("pdf_anchor", {}).get("literal")):
            return True
    return False


def assess_documentary_page(receipt, lot, ref, page, keys, row):
    """Whole-register comparison, including calendars with no printed punches."""
    rec = page["page_record"]
    if (receipt.get("schema") != SCHEMA or receipt.get("lot") != lot
            or receipt.get("ref") != ref or ref != page["page_ref"]
            or receipt.get("source_digest") != rec["source_digest"]
            or not _digest(rec["source_digest"]) or rec.get("source_mismatch")
            or receipt.get("page_no") != row["page"] or int(rec["page_no"]) != row["page"]
            or row["source_sha256"] != rec["source_digest"]
            or receipt.get("keys") != list(keys) or receipt.get("page_sha") != fingerprint(page)
            or receipt.get("scope") not in ("all_calendar_rows_and_printed_punches", HOLD_SCOPE)
            or not _digest(receipt.get("report_sha256"))
            or not _digest(receipt.get("inventory_sha256"))
            or not _digest(receipt.get("proof_row_sha256"))):
        return None
    ready = _ready_occurrences(page)
    excluded = {e["id"] for e in page["entities"] if e["type"] == "event" and e.get("excluded")}
    if excluded and (receipt.get("scope") == HOLD_SCOPE
                     or not isinstance(receipt.get("excluded_copies"), dict)
                     or set(receipt["excluded_copies"]) != excluded):
        return None
    if (receipt.get("occurrences_sha") != fingerprint(ready)
            or len(ready) != row["events"]
            or len(ready) + len(excluded) != sum(e["type"] == "event" for e in page["entities"])
            or any(e["type"] == "event" and e["id"] not in ready
                   and not _proved_copy(e, page, ready, receipt.get("excluded_copies"))
                   for e in page["entities"])):
        return None
    if receipt["scope"] == HOLD_SCOPE:
        reason = _hold_reason(receipt, page, ready)
        if reason and receipt.get("unresolved") == [reason]:
            return dict(coverage_assessment="unknown", coverage_reason=reason,
                        withdraw_publication=True)
        return None
    if receipt.get("printed") != len(ready) or receipt.get("unresolved") != []:
        return None
    return dict(coverage_assessment="confirmed", coverage_basis_detail="independent_whole_page",
                coverage_reason="verified_documentary_calendar_and_punches")
