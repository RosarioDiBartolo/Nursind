"""Verify saved AI decisions against the current identity and approved page scope."""
import json
import re

from core.pipeline.fingerprints import fingerprint
from core.workspace.historical_review_coverage import CONTRACTS, SCOPE_SCHEMA

_ACTION = "accept_saved_reading_state"
_POLICY = "nursind.accepted_saved_reading.v1"
_HEX = re.compile("[0-9a-f]{64}")


def _digest(value):
    return isinstance(value, str) and _HEX.fullmatch(value) is not None


def _whole_page(db, row, ref, reading):
    candidates = db.execute("""
        SELECT key,value FROM metadata WHERE key GLOB ?
        AND json_extract(value,'$.reading_sha')=? LIMIT 2
    """, (SCOPE_SCHEMA + ":*", reading)).fetchall()
    if len(candidates) != 1:
        return False
    key, value = candidates[0]
    receipt = json.loads(value)
    return (key.endswith(":" + fingerprint(receipt))
            and receipt.get("schema") == SCOPE_SCHEMA
            and receipt.get("scope") == "whole_source_page"
            and receipt.get("contract") in CONTRACTS
            and receipt.get("source_digest") == row["source_sha256"]
            and receipt.get("page_no") == row["page"]
            and receipt.get("page_ref") == ref
            and receipt.get("response_complete") is True
            and not receipt.get("explicit_limit")
            and _digest(receipt.get("assignment_artifact_sha256"))
            and _digest(receipt.get("response_artifact_sha256")))


def archived_review(db, lot, ref, row):
    """State decisions alone, even successful diagnostic responses, do not assert scope."""
    entries = [e for e in row.get("review_evidence") or []
               if e.get("source") == _ACTION and e.get("status") == "ok"]
    if not entries or row["review_status"] != "not_reviewed":
        return None
    invalid = "ai_archive_binding_unproven"
    if (len(entries) != 1 or row["coverage_basis"] != "user_attested"
            or row["page_state"] != "READY" or not _digest(entries[0].get("digest"))):
        return invalid
    identity = db.execute("""
        SELECT p.doc,d.composition_key,d.projection_key FROM pages p
        JOIN document_projection d ON p.lot=d.lot AND p.doc=d.doc
        WHERE p.lot=? AND p.ref=?
    """, (lot, ref)).fetchone()
    if not identity:
        return invalid
    key = f"{_POLICY}:{fingerprint([lot, identity[0]])}:{fingerprint(ref)}"
    hit = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    if not hit:
        return invalid
    decision = json.loads(hit[0])
    digest = fingerprint(decision)
    binding, proof = decision["binding"], decision["proof"]
    if (digest != entries[0]["digest"] or decision["schema"] != _POLICY
            or decision["target"] != "READY" or proof["status"] != "ok"
            or proof["kind"] != "archive" or not all(_digest(proof.get(field))
                for field in ("reading", "artifact", "receipt"))
            or (binding["lot"], binding["ref"], binding["sha"], binding["page"])
            != (lot, ref, row["source_sha256"], row["page"])
            or binding["projection"] != list(identity[1:])):
        return invalid
    journal = db.execute("""
        SELECT json_extract(detail,'$.decisions') FROM changes
        WHERE revision=? AND action=? AND lot=?
    """, (decision["revision"], _ACTION, lot)).fetchone()
    if not journal or digest not in json.loads(journal[0]):
        return invalid
    if not _whole_page(db, row, ref, proof["reading"]):
        return "ai_archive_scope_unproven"
    return "ai_archive_success"
