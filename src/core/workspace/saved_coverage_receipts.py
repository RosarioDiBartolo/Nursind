"""Verify saved AI decisions against the current identity and approved page scope."""
from datetime import date
from hashlib import sha256
import json
import re

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.historical_review_coverage import CONTRACTS, SCOPE_SCHEMA

_ACTION = "accept_saved_reading_state"
_POLICY = "nursind.accepted_saved_reading.v1"
_HEX = re.compile("[0-9a-f]{64}")
_CLOCK = re.compile(r"(?:(?:[01][0-9]|2[0-3]):[0-5][0-9]|24:00)")


def _digest(value):
    return isinstance(value, str) and _HEX.fullmatch(value) is not None


def _reading_digest(observations):
    """Rebuild the blind reading exactly, including duplicates and literal 24:00."""
    if not isinstance(observations, list):
        raise ValueError("invalid observations")
    readings = []
    for event in observations:
        day = date.fromisoformat(event["date"])
        direction, clock = event["direction"], event["time"]
        if (event["type"] != "event" or day.isoformat() != event["date"]
                or type(event["day"]) is not int or day.day != event["day"]
                or direction not in ("E", "U") or not _CLOCK.fullmatch(clock)):
            raise ValueError("invalid reading")
        readings.append(f"{day} {direction}{clock.replace(':', '')}")
    return sha256("\n".join(sorted(readings)).encode()).hexdigest()


def _review_key(revision, detail, source_id, lot, ref, body):
    receipt = detail["review_scope"]
    if (receipt["schema"] != "nursind.review_receipt.v1" or receipt["status"] != "ok"
            or receipt["scope"] != "whole_source_page" or receipt["verified_by"] != "coordinator"
            or detail["sources"] != [source_id] or receipt["source_id"] != source_id
            or body["schema"] != "nursind.observations.v2" or not isinstance(body["pages"], list)
            or fingerprint([lot, ref, "ai", body]) != source_id):
        return None
    page, = body["pages"]
    source, meta = body["source"], page["metadata"]
    prior, number, digest = meta["prior_revision"], meta["page_no"], page["source_digest"]
    key = f"{digest}-{number}"
    if (source["type"] != "ai" or source["run_id"] != receipt["assignment"]
            or not all(isinstance(s, str) and s.strip() for s in (
                source["agent"], source["run_id"], page["revision"], meta["assignment"], meta["pilot_id"]))
            or type(prior) is not int or type(receipt["prior_revision"]) is not int
            or prior != receipt["prior_revision"] or not 0 <= prior < revision
            or type(number) is not int or number < 1 or not _digest(digest)
            or receipt["page_key"] != key or page["page_ref"] != ref
            or page["status"] != "ok" or meta["scope"] != receipt["scope"]
            or meta["whole_page_success"] is not True or meta["limit"] is not None
            or not _digest(meta["before_events_sha256"])
            or receipt["reading_sha"] != fingerprint(page)
            or meta["reading_sha256"] != _reading_digest(page["observations"])):
        return None
    return key, lot, ref


def review_receipts(db, revision):
    """Index only attested readings. Activation changes event import, not document scope."""
    keys = set()
    tables, = db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' "
                         "AND name IN ('sources','changes')").fetchone()
    if tables != 2:
        return keys
    with progress_operation("Coverage | Workspace review receipts") as progress:
        rows = db.execute("""
            SELECT c.revision,c.detail,s.id,s.lot,s.ref,s.payload
            FROM changes c CROSS JOIN sources s
            WHERE c.action='stage_ai' AND c.revision<=? AND c.lot=s.lot
              AND s.id=CASE WHEN json_valid(c.detail)
                            THEN json_extract(c.detail,'$.review_scope.source_id') END
              AND s.kind='ai' AND s.active IN (0,1)
        """, (revision,))
        for rev, detail, ident, lot, ref, payload in rows:
            progress.advance()
            try:
                key = _review_key(rev, json.loads(detail), ident, lot, ref, json.loads(payload))
            except (KeyError, TypeError, ValueError):
                continue  # Malformed evidence never supersedes independent proofs.
            if key:
                keys.add(key)
        progress.finish(details=f"verified aliases={len(keys)}")
    return keys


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
