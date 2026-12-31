"""Replay explicit operator decisions for a saved AI reading on an unchanged page.

The decision is state-only. Never turn a partial reading into a successful
review, attest independent coverage, or remove an outstanding observation.
"""
from hashlib import sha256
import json
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import stored_page_state


POLICY = "nursind.accepted_saved_reading.v1"
ACTION = "accept_saved_reading_state"


def decision_prefix(lot, doc):
    return POLICY + ":" + fingerprint([lot, doc]) + ":"


def _digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def page_binding(db, lot, row, keys):
    """Include inactive sources, explicit exclusions and the actual event inventory."""
    ref = row["ref"]
    args = lot, ref
    raw, = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args).fetchone()
    sources = db.execute("SELECT id,kind,origin,active,payload FROM sources "
                         "WHERE lot=? AND ref=? ORDER BY id", args)
    ready = db.execute("SELECT entity_id,payload FROM ready_projection "
                       "WHERE lot=? AND ref=? ORDER BY entity_id", args)
    return dict(lot=lot, ref=ref, sha=row["source_sha256"], page=row["page"],
                projection=list(keys), before=fingerprint(row), detail=sha256(raw).hexdigest(),
                sources=fingerprint([tuple(s) for s in sources]),
                ready=fingerprint([tuple(r) for r in ready]))


def _reading_matches(db, lot, row, proof):
    status = proof["status"]
    if status not in {"ok", "partial"} or not _digest(proof["reading"]):
        return False
    args = lot, row["ref"]
    sources = db.execute("SELECT id,payload FROM sources WHERE lot=? AND ref=? "
                         "AND kind='ai' AND active=1", args).fetchall()
    if proof["kind"] == "archive":
        # The operator's signed-off manifest binds both original artifact
        # digests. A diagnostic response is never installed as an AI source.
        return (not sources and row.get("review_status") == "not_reviewed"
                and _digest(proof.get("artifact")) and _digest(proof.get("receipt")))
    if proof["kind"] != "active" or len(sources) != 1:
        return False
    ident, payload = sources[0]
    source = json.loads(payload)
    reading, = source["pages"]
    raw, = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args).fetchone()
    review = json.loads(zlib.decompress(raw))["page"]["ai_review"]
    return (ident == fingerprint([lot, row["ref"], "ai", source])
            and source["schema"] == "nursind.observations.v2"
            and fingerprint(reading) == proof["reading"]
            and reading["page_ref"] == row["ref"]
            and reading["source_digest"] == row["source_sha256"]
            and row["review_status"] == reading["status"] == review["status"] == status
            and review["source"] == source["source"]
            and review["observations"] == reading["observations"])


def accepted_row(db, lot, row, keys, decision):
    """Called only for decisions pinned in the Workspace change journal."""
    if (stored_page_state(row, "effective") != "REVIEW_REQUIRED"
            or row["state"] != "REVIEW_REQUIRED" or row["page_kind"] != "events_table"
            or row.get("manual_reviewed") or row.get("manual_classification")
            or row.get("geometry_gap_ids") or row.get("new_operational_gap_ids")
            or row.get("projection_technical_failure") or row.get("operational_queue_eligible")
            or row.get("legacy_functional_state") not in {"READY", "REVIEW_REQUIRED"}
            or any(v and k != "review_pending" for k, v in row["delivery_counts"].items())
            or row["coverage_basis"] != "unknown" or row.get("independent_coverage_confirmed")
            or decision["schema"] != POLICY or decision["target"] != "READY"
            or decision["binding"] != page_binding(db, lot, row, keys)
            or not _reading_matches(db, lot, row, decision["proof"])):
        return row
    evidence = dict(source=ACTION, digest=fingerprint(decision), status=decision["proof"]["status"],
                    prior_reason=row["page_state_reason"], prior_coverage=row["coverage_reason"])
    reason = row["coverage_reason"]
    result = dict(row, state="READY", page_state="READY", page_state_reason="diagnostic_residual",
                  coverage_basis="user_attested",
                  coverage_reason=ACTION if reason == "independent_whole_page_evidence_missing" else reason,
                  review_evidence=[*row["review_evidence"], evidence],
                  review_history_present=True, diagnostic_only=True, operational_queue_eligible=False,
                  gap_evidence=[dict(g, disposition="diagnostic") for g in row["gap_evidence"]])
    stored_page_state(result, "effective")
    return result


def _validate_retained_row(db, lot, row, keys, decision):
    """A scoped writer may carry forward an already materialized sibling."""
    digest = fingerprint(decision)
    if not any(isinstance(item, dict) and item.get("source") == ACTION
               for item in row.get("review_evidence", ())):
        return
    old = db.execute("SELECT payload FROM explorer_projection "
                     "WHERE lot=? AND ref=? AND stage='effective'", (lot, row["ref"])).fetchone()
    bound = decision["binding"]
    current = page_binding(db, lot, row, keys)
    # Compare the materialized row to its stored image. The original decision
    # hashed the pre-transition row, so compare its other dependencies separately.
    if (not old or fingerprint(json.loads(old[0])) != current["before"]
            or dict(current, before=bound["before"]) != bound
            or row["review_evidence"][-1].get("digest") != digest):
        raise ValueError("stale_saved_reading_projection")


def apply_recorded_decisions(db, lot, result, keys):
    """Revalidate the exact prior image on refresh. Stale decisions never travel."""
    prefix = decision_prefix(lot, result["document"])
    decisions = dict(db.execute("SELECT key,value FROM metadata WHERE key GLOB ?", (prefix + "*",)))
    if not decisions:
        return result
    rows = []
    for item in result["rows"]:
        owner, ref, stage, raw, *rest = item
        value = decisions.get(prefix + fingerprint(ref)) if owner == lot and stage == "effective" else None
        if value:
            decision = json.loads(value)
            record = db.execute("SELECT detail FROM changes WHERE revision=? AND action=? AND lot=?",
                                (decision["revision"], ACTION, lot)).fetchone()
            if not record or fingerprint(decision) not in json.loads(record[0])["decisions"]:
                raise ValueError("unbound_saved_reading_decision")
            row = json.loads(raw)
            if row["ref"] != ref:
                raise ValueError("saved_reading_reference_changed")
            _validate_retained_row(db, lot, row, keys, decision)
            projected = accepted_row(db, lot, row, keys, decision)
            if projected is not row:
                item = (lot, ref, stage, json.dumps(projected, ensure_ascii=False, separators=(",", ":")), *rest)
        rows.append(item)
    return dict(result, rows=rows)
