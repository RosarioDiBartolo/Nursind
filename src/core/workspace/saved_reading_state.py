"""Replay explicit operator decisions for a saved AI reading on an unchanged page.

The decision is state-only. Never turn a partial reading into a successful
review, attest independent coverage, or remove an outstanding observation.
"""
from contextlib import contextmanager
from hashlib import sha256
import json
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.canonical_page_state import stored_page_state


POLICY = "nursind.accepted_saved_reading.v1"
ACTION = "accept_saved_reading_state"


def decision_prefix(lot, doc):
    return POLICY + ":" + fingerprint([lot, doc]) + ":"


def _digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _sources_digest(db, lot, ref, *, omit=None):
    sources = db.execute("SELECT id,kind,origin,active,payload FROM sources "
                         "WHERE lot=? AND ref=? ORDER BY id", (lot, ref))
    return fingerprint([tuple(s) for s in sources if omit is None or s[0] != omit])


def page_binding(db, lot, row, keys):
    """Include inactive sources, explicit exclusions and the actual event inventory."""
    ref = row["ref"]
    args = lot, ref
    raw, = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args).fetchone()
    ready = db.execute("SELECT entity_id,payload FROM ready_projection "
                       "WHERE lot=? AND ref=? ORDER BY entity_id", args)
    return dict(lot=lot, ref=ref, sha=row["source_sha256"], page=row["page"],
                projection=list(keys), before=fingerprint(row), detail=sha256(raw).hexdigest(),
                sources=_sources_digest(db, lot, ref),
                ready=fingerprint([tuple(r) for r in ready]))


def _reading_matches(db, lot, row, proof):
    status = proof["status"]
    if status not in {"ok", "partial"} or not _digest(proof["reading"]):
        return False
    args = lot, row["ref"]
    if proof["kind"] == "coordinator_stage":
        from core.integration.workspace_review_receive import checked_reading, matches_effective

        if status != "ok" or not _digest(proof.get("source_id")):
            return False
        try:
            page = checked_reading(db, *args, proof["source_id"])
            return (page["status"] == "ok" and page["page_ref"] == row["ref"]
                    and page["source_digest"] == row["source_sha256"]
                    and page["metadata"]["page_no"] == row["page"]
                    and fingerprint(page) == proof["reading"]
                    and matches_effective(db, *args, page))
        except (KeyError, TypeError, ValueError):
            return False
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


def _journal(db, lot, decision):
    record = db.execute("SELECT detail FROM changes WHERE revision=? AND action=? AND lot=?",
                        (decision["revision"], ACTION, lot)).fetchone()
    detail = json.loads(record[0]) if record else {}
    if (decision["schema"] != POLICY or decision["target"] != "READY"
            or not isinstance(detail.get("decisions"), list)
            or detail["decisions"].count(fingerprint(decision)) != 1):
        raise ValueError("unbound_saved_reading_decision")
    return detail


def _materialized(db, lot, ref):
    item = db.execute("""
        SELECT p.doc,d.composition_key,d.projection_key,e.payload
        FROM pages p JOIN document_projection d ON d.lot=p.lot AND d.doc=p.doc
        JOIN explorer_projection e ON e.lot=p.lot AND e.ref=p.ref AND e.stage='effective'
        WHERE p.lot=? AND p.ref=?
    """, (lot, ref)).fetchone()
    if not item:
        raise ValueError("missing_saved_reading_projection")
    key = decision_prefix(lot, item[0]) + fingerprint(ref)
    value = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    row = json.loads(item[3])
    if (not value or row["ref"] != ref or stored_page_state(row, "effective") != "READY"
            or not row.get("review_evidence") or row["review_evidence"][-1]["source"] != ACTION):
        raise ValueError("missing_saved_reading_decision")
    decision = json.loads(value[0])
    if row["review_evidence"][-1]["digest"] != fingerprint(decision):
        raise ValueError("stale_saved_reading_projection")
    return item[0], list(item[1:3]), row, key, decision


def _original_row(row, binding, omit=None):
    """Undo only the state overlay. The original signed hash must match exactly."""
    evidence = row["review_evidence"]
    prior = [e for e in evidence[:-1] if omit is None or e != dict(id=omit, source="ai")]
    before = dict(row, state="REVIEW_REQUIRED", page_state="REVIEW_REQUIRED",
                  page_state_reason=evidence[-1]["prior_reason"], coverage_basis="unknown",
                  coverage_reason=evidence[-1]["prior_coverage"], review_evidence=prior)
    if fingerprint(before) == binding["before"]:
        return before
    # Older projections can carry pending operational issues before acceptance.
    selected = set(row.get("selected_gap_ids", ()))
    gaps = [dict(g, disposition="diagnostic" if g.get("source") == "semantic_gap"
                 and g["id"] not in selected else "operational") for g in row["gap_evidence"]]
    for protected in (True, False):
        candidate = dict(before, review_history_present=protected, diagnostic_only=protected,
                         gap_evidence=gaps)
        if fingerprint(candidate) == binding["before"]:
            return candidate
    raise ValueError("saved_reading_original_row_changed")


def _check_sibling_date(db, lot, body, page):
    """Only a day change of a pristine Parsed event may accompany sibling additions."""
    from core.integration.revision_values import event_attributes, validate_changes

    changes = body.get("changes")
    if (not isinstance(changes, dict) or set(changes) != {"date"} or not changes["date"]
            or not body.get("target_id") or body.get("revision") != page["revision"]):
        raise ValueError("saved_reading_sibling_edit")
    validate_changes(changes)
    hit = db.execute("SELECT payload FROM parsed_entities WHERE lot=? AND ref=? AND id=? "
                     "AND kind='event'", (lot, page["page_ref"], body["target_id"])).fetchone()
    event = json.loads(hit[0]) if hit else {}
    if (not event or fingerprint(event) != body.get("expected_entity")
            or event.get("id") != body["target_id"] or event.get("page_ref") != page["page_ref"]
            or event.get("provenance", {}).get("origin") != "parser" or event.get("excluded")
            or event.get("attribute_provenance") or event.get("revision_ids") or event.get("base_value")):
        raise ValueError("saved_reading_sibling_target")
    attrs = event_attributes(event)
    old, new = attrs["date"], changes["date"]
    dates = [o["date"] for o in page["observations"]
             if o["time"] == attrs["time"] and o["direction"] == attrs["direction"]]
    if (not old or old[:7] != new[:7] or old in dates or dates.count(new) != 1
            or attrs["time"] in {"00:00", "24:00"}):
        raise ValueError("saved_reading_sibling_date")


def _sibling_keys(ws, db, lot, doc, ref, ids, prior):
    """Removing just the declared changes on one sibling must restore both old keys."""
    from core.integration.workspace_review_receive import checked_reading
    from core.workspace.projection import identities, proof_document

    sources = ws._sources(db, lot, doc)
    edits = [s for s in sources if s["id"] in ids]
    if (len(edits) != len(ids) or len({s["ref"] for s in edits}) != 1
            or len({s["payload"].get("review_source_id") for s in edits}) != 1):
        raise ValueError("saved_reading_sibling_scope")
    page = None
    targets = set()
    for s in edits:
        body = s["payload"]
        if (s["ref"] == ref or not s["active"] or s["kind"] != "history" or s["origin"] != "ai"
                or s["id"] != fingerprint([lot, s["ref"], "history", body])
                or body.get("operation") != "ENTITY_REVISION" or body.get("action") not in {"CREATE", "UPDATE"}
                or body.get("page_ref") != s["ref"] or body.get("workspace_after_ai") is not True
                or body.get("source_origin") != "ai_integration" or not _digest(body.get("review_source_id"))):
            raise ValueError("saved_reading_sibling_source")
        if page is None:
            page = checked_reading(db, lot, s["ref"], body["review_source_id"])
        if body.get("source_digest") != page["source_digest"]:
            raise ValueError("saved_reading_sibling_document")
        if body["action"] == "UPDATE":
            _check_sibling_date(db, lot, body, page)
            if body["target_id"] in targets:
                raise ValueError("saved_reading_sibling_duplicate")
            targets.add(body["target_id"])
    manifest = json.loads(db.execute("SELECT manifest FROM lots WHERE id=?", (lot,)).fetchone()[0])
    digest, packets = manifest["document_hashes"][doc], proof_document(manifest, doc)
    without = [s for s in sources if s["id"] not in ids]
    if list(identities(digest, without, proof_packets=packets)) != prior:
        raise ValueError("saved_reading_prior_projection_changed")
    return list(identities(digest, sources, proof_packets=packets))


def _include_inactive(db, lot, doc, before, ident):
    from core.integration.workspace_review_receive import checked_reading, matches_effective
    from core.workspace.page_state_storage import archive_history, history_context, source_history

    ref = before["ref"]
    source = db.execute("SELECT 1 FROM sources WHERE lot=? AND ref=? AND id=? "
                        "AND kind='ai' AND origin='ai' AND active=0", (lot, ref, ident)).fetchone()
    if not source or not matches_effective(db, lot, ref, checked_reading(db, lot, ref, ident)):
        raise ValueError("saved_reading_inactive_source_mismatch")
    evidence = history_context(source_history(db, lot, doc), archive_history(db, lot, doc),
                               before)["review_evidence"]
    added = dict(id=ident, source="ai")
    if evidence.count(added) != 1 or [e for e in evidence if e != added] != before["review_evidence"]:
        raise ValueError("saved_reading_history_changed")
    return dict(before, review_evidence=evidence)


def _renewal_plan(ws, db, lot, ref, expected, siblings, inactive):
    doc, keys, row, key, current = _materialized(db, lot, ref)
    detail = _journal(db, lot, current)
    replay = fingerprint(current) != expected
    request = dict(sibling_source_ids=siblings, inactive_source_id=inactive)
    if replay:
        if detail.get("request") != request or fingerprint(detail.get("previous")) != expected:
            raise ValueError("saved_reading_decision_changed")
        old = detail["previous"]
        _journal(db, lot, old)
    else:
        old = current
    bound = old["binding"]
    original = _original_row(row, bound, inactive if replay else None)
    check = page_binding(db, lot, original, bound["projection"])
    if inactive:
        check["sources"] = _sources_digest(db, lot, ref, omit=inactive)
    if (check != bound or not 0 < old["revision"] <= current["revision"] <= ws._revision(db)
            or keys != current["binding"]["projection"]):
        raise ValueError("saved_reading_binding_changed")
    before = _include_inactive(db, lot, doc, original, inactive) if inactive else original
    new_keys = _sibling_keys(ws, db, lot, doc, ref, siblings, bound["projection"]) if siblings else keys
    decision = dict(old, binding=page_binding(db, lot, before, new_keys),
                    revision=current["revision"] if replay else ws._revision(db) + 1)
    projected = accepted_row(db, lot, before, new_keys, decision)
    marker = dict(row["review_evidence"][-1], digest=fingerprint(decision))
    expected_row = dict(row, review_evidence=[*before["review_evidence"], marker])
    if (fingerprint(projected) != fingerprint(expected_row)
            or replay and (current != decision or row != projected)):
        raise ValueError("saved_reading_renewal_not_equivalent")
    journal = dict(decisions=[fingerprint(decision)], previous=old, request=request)
    return key, projected, decision, journal, replay


@contextmanager
def renew_saved_decision(ws, db, lot, ref, *, expected_digest, expected_revision,
                         sibling_source_id=None, inactive_source_id=None):
    """Renew one pinned READY decision inside the writer transaction.

    For sibling edits publish the scoped document from a fresh snapshot inside
    this block. For one staged inactive reading no projection write is required.
    Retry with the original decision digest and the current Workspace revision.
    """
    siblings = list(sibling_source_id) if isinstance(sibling_source_id, tuple) else (
        [] if sibling_source_id is None else [sibling_source_id])
    if (not db.in_transaction or not _digest(expected_digest) or type(expected_revision) is not int
            or bool(siblings) == (inactive_source_id is not None)
            or not all(_digest(s) for s in siblings) or len(set(siblings)) != len(siblings)
            or inactive_source_id is not None and not _digest(inactive_source_id)):
        raise ValueError("saved_reading_renewal_scope")
    ws._check(db, expected_revision)
    with progress_operation("Workspace | renew protected READY decision", total=2) as progress:
        db.execute("SAVEPOINT renew_saved_decision")
        try:
            args = ws, db, lot, ref, expected_digest, siblings, inactive_source_id
            key, projected, decision, journal, replay = _renewal_plan(*args)
            digest = fingerprint(decision)
            if not replay:
                ws._record(db, ACTION, lot, detail=journal)
                db.execute("UPDATE metadata SET value=? WHERE key=?", (json.dumps(decision), key))
                db.execute("UPDATE explorer_projection SET payload=? WHERE lot=? AND ref=? AND stage='effective'",
                           (json.dumps(projected, ensure_ascii=False, separators=(",", ":")), lot, ref))
            progress.advance()
            progress.set_activity("verify scoped projection")
            yield decision
            # Recheck both journal entries, receipt, effective content and document
            # keys after publication, exactly as a subsequent read-only retry would.
            _, _, applied, _, verified = _renewal_plan(*args)
            if not verified or fingerprint(applied) != digest:
                raise ValueError("saved_reading_renewal_not_published")
            progress.advance()
        except BaseException:
            db.execute("ROLLBACK TO renew_saved_decision")
            raise
        finally:
            db.execute("RELEASE renew_saved_decision")
        progress.finish(details=f"verified=1 renewed={int(not replay)} reused={int(replay)}")
