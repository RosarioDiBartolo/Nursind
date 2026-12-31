"""Verify approved batch artifacts before the normal transactional AI import."""
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

from core.integration.review_inputs import route_review
from core.integration.review_page_identity import normalized_pdf_digest, physical_page
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.historical_review_coverage import SCOPE_SCHEMA


def integrate_review(ws, args):
    approved = args.approved_review_scope
    with progress_operation("Workspace | integrazione AI") as progress:
        progress.set_activity(f"verifica pacchetto e risposta | attestazioni={len(approved)}")
        artifacts = (args.package, args.response)
        hashes = tuple(map(file_digest, artifacts)) if approved else ()
        routed = route_review(args.run, *artifacts)
        if args.assignment not in routed["groups"]:
            raise ValueError("Assignment not in package")
        pages = routed["groups"][args.assignment]
        payload = {**routed["payload"], "pages": pages}
        scopes = {}
        if approved:
            if hashes != tuple(map(file_digest, artifacts)):
                raise ValueError("Review artifacts changed during routing")
            assigned = {a["page_ref"]: p for p in routed["manifest"]["pages"]
                        for a in p["assignments"] if a["lot"] == args.assignment}
            readings = {p["page_ref"]: p for p in pages}
            for path, digest in approved:
                scope = json.loads(Path(path).read_text(encoding="utf-8-sig"))
                if not isinstance(scope, dict) or not isinstance(scope.get("page_ref"), str):
                    raise ValueError("Invalid review scope")
                ref = scope["page_ref"]
                if (ref in scopes or ref not in readings or scope.get("schema") != SCOPE_SCHEMA
                        or fingerprint(scope) != digest
                        or hashes != (scope.get("assignment_artifact_sha256"),
                                      scope.get("response_artifact_sha256"))
                        or physical_page(assigned[ref]) != (scope.get("source_digest"), scope.get("page_no"))
                        or scope.get("review_revision") != readings[ref]["revision"]
                        or scope.get("reading_sha") != fingerprint(readings[ref])
                        or scope.get("run_id") != payload["source"].get("run_id")):
                    raise ValueError("Unbound or ambiguous review scope")
                scopes[ref] = scope
            with ZipFile(args.package) as archive:
                for ref in scopes:
                    entry = assigned[ref]
                    pdf = archive.read(entry["pdf"])
                    if (sha256(pdf).hexdigest() != entry["exported_pdf_sha256"]
                            or normalized_pdf_digest(pdf) != entry["normalized_pdf_sha256"]):
                        raise ValueError("Review page PDF does not match package manifest")
        progress.set_activity(f"composizione e proiezione | pagine={len(pages)}")
        result = ws.import_ai(args.lot, payload, scope_receipts=scopes,
                              approved_scope_digests={digest for _, digest in approved})
        progress.finish(details=f"pagine={len(pages)} | attestazioni={len(scopes)} | "
                                f"revisione={result['revision']} | DB={ws.path}")
        return result


def _effective_row(db, lot, ref):
    raw, = db.execute("SELECT payload FROM explorer_projection "
                      "WHERE lot=? AND ref=? AND stage='effective'", (lot, ref)).fetchone()
    return json.loads(raw)


def _protected(db, lot, doc, expected):
    from core.workspace.saved_reading_state import decision_prefix, _journal
    rows = db.execute("SELECT key,value FROM metadata WHERE key GLOB ?", (decision_prefix(lot, doc) + "*",))
    decisions = {}
    for key, raw in rows:
        item = json.loads(raw)
        ref = item["binding"]["ref"]
        if key != decision_prefix(lot, doc) + fingerprint(ref) or ref in decisions:
            raise ValueError("Invalid protected page key")
        _journal(db, lot, item)
        decisions[ref] = item
    if {r: fingerprint(d) for r, d in decisions.items()} != expected:
        raise ValueError("Protected decisions changed or not explicitly pinned")
    return decisions


def _unique_page(db, lot, ref, row):
    aliases = db.execute("""
        SELECT p.lot,p.ref FROM pages p CROSS JOIN explorer_projection e
          ON e.lot=p.lot AND e.ref=p.ref AND e.stage='effective'
        WHERE p.number=? AND p.lot NOT GLOB ':parse:*'
          AND json_extract(e.payload,'$.source_sha256')=?""", (row["page"], row["source_sha256"]))
    if [tuple(r) for r in aliases] != [(lot, ref)]:
        raise ValueError("Resolve physical page aliases first")


def _check_regeneration(ws, db, lot, doc, refs, composed):
    """Prove that a normal refresh can regenerate each renewed decision from its inputs."""
    from core.workspace.documentary_addition_storage import publish_scoped, snapshot

    before = snapshot(db, lot, doc)
    db.execute("SAVEPOINT verify_regeneration")
    try:
        publish_scoped(ws, db, lot, composed, refs, before)
        if snapshot(db, lot, doc) != before:
            raise ValueError("A protected page changed on regeneration")
    finally:
        db.execute("ROLLBACK TO verify_regeneration")
        db.execute("RELEASE verify_regeneration")


def _project_change(ws, db, lot, ref, doc, source, reading, additions, corrections, pinned, progress, scope):
    from contextlib import ExitStack
    from core.integration.workspace_review_receive import before_signature, matches_effective
    from core.workspace.documentary_addition_storage import publish_scoped, snapshot
    from core.workspace.integrated_review import checked_revisions, verify_composition
    from core.workspace.saved_reading_state import renew_saved_decision

    signature = before_signature(db, lot, ref)
    if signature != reading["metadata"]["before_events_sha256"]:
        raise ValueError("Event inventory changed before editing")
    version = ws._revision(db)
    progress.set_activity("recompose original document")
    before = ws._compose(db, lot, doc=doc)
    items = checked_revisions(db, lot, ref, ws._page(before, ref), reading,
                              source, additions, corrections, version, **scope)
    ids = [ws._add_source(db, lot, ref, "history", "ai", item) for item in items]
    progress.set_activity("validate proposed changes and all siblings")
    after = ws._compose(db, lot, doc=doc)
    verify_composition(before, after, ref, items)
    with ExitStack() as stack:
        for sibling in pinned.keys() - {ref}:
            stack.enter_context(renew_saved_decision(
                ws, db, lot, sibling, expected_digest=pinned[sibling],
                expected_revision=ws._revision(db), sibling_source_id=tuple(ids)))
        saved = snapshot(db, lot, doc)
        publish_scoped(ws, db, lot, after, {ref}, saved)
        result = snapshot(db, lot, doc)
        for table in ("detail_projection", "explorer_projection", "ready_projection"):
            def unchanged(rows):
                return [r for r in rows if r[1] != ref or table == "explorer_projection" and r[2] == "parsed"]
            if unchanged(saved[table]) != unchanged(result[table]):
                raise ValueError("Out-of-scope projection change")
        if not matches_effective(db, lot, ref, reading):
            raise ValueError("The change did not reconcile all occurrences")
    if pinned.keys() - {ref}:
        _check_regeneration(ws, db, lot, doc, pinned.keys() - {ref}, after)
    ws._record(db, "event_revision", lot, ids[0], detail=dict(
        review_source_id=source, sources=ids, prior_revision=version, prior_signature=signature,
        effective_signature=before_signature(db, lot, ref), created=len(additions),
        updated=len(corrections), target_ids=[c[0] for c in corrections],
        excluded_ids=[pin[0] for pin in scope["exclusions"]], boundary_count=len(scope["boundaries"]),
        documentary_source=scope["documentary"][0] if scope["documentary"] else None))
    return ids


def _coordinate(ws, db, lot, ref, expected, source, stage, pinned, additions, corrections, decide, progress, scope):
    from core.integration.workspace_review_receive import checked_reading, matches_effective, stage_page
    from core.workspace.canonical_page_state import stored_page_state
    from core.workspace.documentary_addition_storage import publish_scoped, snapshot
    from core.workspace.integrated_review import decide_checked_page
    from core.workspace.page_state_storage import archive_history
    from core.workspace.saved_reading_state import renew_saved_decision

    if type(expected) is not int or (source is None) == (stage is None):
        raise ValueError("Pin the revision and supply one assignment or saved source")
    ws._check(db, expected)
    ws._require_projection(db, lot)
    doc = ws._doc(db, lot, ref)
    row = _effective_row(db, lot, ref)
    initial = stored_page_state(row, "effective")
    if (initial not in {"READY", "REVIEW_REQUIRED"} or row.get("manual_classification")
            or row.get("projection_technical_failure") or row.get("manual_reviewed")
            or (archive_history(db, lot, doc).get(ref) or (None,))[0] == "HOLD_UNKNOWN"):
        raise ValueError("Resolve status or protected history first")
    _unique_page(db, lot, ref, row)
    previous = _protected(db, lot, doc, pinned)
    if scope["exclusions"] and (ref not in previous or initial != "READY" or not decide):
        raise ValueError("Pin and renew the protected decision to exclude events")
    if stage is not None:
        record = stage_page(ws, db, lot, ref, **stage)
        source = record["source_id"]
        if record["status"] == "partial":
            if ref in pinned or additions or corrections or decide or any(scope.values()):
                raise ValueError("A partial reading cannot renew protection or authorize a full delta")
            return dict(source_id=source, state=initial, exact=False, status="partial", sources=[])
    reading = checked_reading(db, lot, ref, source)
    exact = matches_effective(db, lot, ref, reading)
    ids = []
    if additions or corrections or any(scope.values()):
        if exact:
            raise ValueError("Already reconciled, do not repeat an edit")
        ids = _project_change(ws, db, lot, ref, doc, source, reading, additions, corrections, pinned, progress, scope)
        exact = True
    elif ref in pinned and initial == "READY":
        if not exact:
            raise ValueError("Conflicting reading of protected page")
        from core.workspace.saved_reading_state import _journal
        prior = previous[ref]
        request = _journal(db, lot, prior).get("request") or {}
        if source not in {request.get("inactive_source_id"), prior["proof"].get("source_id")}:
            with renew_saved_decision(ws, db, lot, ref, expected_digest=pinned[ref],
                                      expected_revision=ws._revision(db), inactive_source_id=source):
                pass
        _check_regeneration(ws, db, lot, doc, {ref}, ws._compose(db, lot, doc=doc))
    current = _effective_row(db, lot, ref)
    if scope["exclusions"] and stored_page_state(current, "effective") != "REVIEW_REQUIRED":
        raise ValueError("Expected the previous decision to require renewal")
    if decide and stored_page_state(current, "effective") == "REVIEW_REQUIRED":
        projected = decide_checked_page(ws, db, lot, ref, source, reading, previous.get(ref))
        progress.set_activity("verify state by regenerating the scoped projection")
        publish_scoped(ws, db, lot, ws._compose(db, lot, doc=doc), {ref}, snapshot(db, lot, doc))
        current = _effective_row(db, lot, ref)
        if current != projected or not matches_effective(db, lot, ref, reading):
            raise ValueError("New decision did not survive replay")
    final = stored_page_state(current, "effective")
    if final != initial and not (decide and final == "READY"):
        raise ValueError("Unapproved change to operational status")
    return dict(source_id=source, state=final, exact=exact,
                status="reconciled" if exact else "pending_delta", sources=ids)


def process_review_page(ws, lot, ref, *, expected, source_id=None, stage=None, decisions=None,
                        additions=(), corrections=(), decide=False, simulate=True,
                        boundaries=(), documentary=(), exclusions=()):
    """Coordinator only. Stage one response or reuse its receipt. A dry run always rolls back."""
    from core.pipeline.progress import compact_progress
    if type(simulate) is not bool or type(decide) is not bool:
        raise ValueError("Explicit booleans required for simulation and acceptance")
    with progress_operation("Workspace | coordinated page review", total=1) as progress:
        progress.set_activity("writer lock and preconditions")
        with ws.transaction(write=True, interactive=True) as db, compact_progress():
            db.execute("SAVEPOINT coordinated_review")
            result = _coordinate(ws, db, lot, ref, expected, source_id, stage, decisions or {},
                                 additions, corrections, decide, progress,
                                 dict(boundaries=boundaries, documentary=documentary, exclusions=exclusions))
            result.update(simulated=simulate, revision=ws._revision(db))
            if simulate:
                db.execute("ROLLBACK TO coordinated_review")
                if ws._revision(db) != expected:
                    raise ValueError("Simulation rollback failed")
            db.execute("RELEASE coordinated_review")
        progress.advance()
        progress.finish(status="success" if result["exact"] else "partial",
                        details=f"simulation={simulate} status={result['status']} "
                                f"edits={len(result['sources'])} revision={expected if simulate else result['revision']}")
        return result
