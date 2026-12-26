"""Private document deltas. Only promotion changes the visible Workspace lot."""

import json
from pathlib import Path

from core.drive.scan.inventory import location
from core.pipeline.fingerprints import fingerprint
from core.pipeline.completion import track_progress
from core.semantic.models import validate_document
from core.workspace.store import Workspace, dump

STEP = "parse_documents"


def staging(lot):
    return ":parse:" + fingerprint(lot)


def active(db, lot):
    row = db.execute("SELECT manifest FROM lots WHERE id=?", (lot,)).fetchone()
    return json.loads(row[0]) if row else dict(document_hashes={}, generation=None)


def inventory_token(db, lot):
    row = db.execute(
        """SELECT input_id,result FROM checkpoint_units WHERE lot=? AND step='extract_documents'
           AND unit='@inventory' AND state='completed'""",
        (lot,),
    ).fetchone()
    if not row:
        raise ValueError("Missing Extract inventory receipt")
    return fingerprint(tuple(row))


def checked_manifest(root, db, lot, info):
    from core.semantic.source import pending_path
    from core.pipeline.checkpoint_store import require_complete

    if pending_path(root).exists():
        raise ValueError("Parsed publication pending")
    require_complete(db, lot)
    stored = active(db, lot)
    if stored.get("storage") != "sqlite" or info["generation"] != stored["generation"]:
        raise ValueError("Stale Parsed revision")
    if stored["extract_inventory"] != inventory_token(db, lot):
        raise ValueError("Extract inventory changed; resume Parse")
    from core.events.extraction.ocr_recovery_overlay import load_approved
    recovery = load_approved(root, lot)
    if stored["parser"].get("ocr_recovery_revision") != (fingerprint(recovery) if recovery else None):
        raise ValueError("Approved OCR recovery changed; resume Parse")
    if any(stored["document_hashes"].get(k) != v for k, v in info["document_hashes"].items()):
        raise ValueError("Invalid Parsed document identity")
    return stored


def read_sqlite(root, info):
    path, lot = location(root)
    ws = Workspace(path)
    with ws.transaction() as db:
        stored = checked_manifest(root, db, lot, info)
        for key, digest in sorted(info["document_hashes"].items()):
            (doc,) = ws._baseline(db, lot, key, parsed=stored)[0]
            if fingerprint(validate_document(doc)) != digest:
                raise ValueError("Corrupt Parsed document")
            yield doc


def stage(ws, cp, claim, doc, result):
    lot = staging(cp.lot)
    with ws.transaction(write=True) as db:
        db.execute("INSERT OR IGNORE INTO lots VALUES(?, '{}', '', 'pending')", (lot,))
        key = doc["document_id"]
        for table in ("parsed_entities", "parsed_gaps"):
            db.execute(
                f"DELETE FROM {table} WHERE lot=? AND ref IN "
                "(SELECT ref FROM pages WHERE lot=? AND doc=?)",
                (lot, lot, key),
            )
        db.execute("DELETE FROM pages WHERE lot=? AND doc=?", (lot, key))
        db.execute("DELETE FROM documents WHERE lot=? AND id=?", (lot, key))
        ws._insert_baseline(db, lot, [doc])
        cp.confirm(claim, result, db=db)


def receipt_document(ws, db, lot, result):
    key, digest = result["key"], result["digest"]
    tmp = staging(lot)
    if db.execute("SELECT 1 FROM documents WHERE lot=? AND id=?", (tmp, key)).fetchone():
        lot = tmp
    (doc,) = ws._baseline(db, lot, key, parsed={"document_hashes": {key: digest}})[0]
    if fingerprint(validate_document(doc)) != digest:
        raise ValueError("Invalid Parsed checkpoint")
    return doc


def _hold_snapshot(ws, db, lot, old, patch, ordered):
    """Check all explicit deferrals and capture the preserved delivery stream."""
    hold = patch['hold']
    if ws._revision(db) != hold['workspace_revision'] or old['generation'] != hold['generation']:
        raise ValueError('Protected parser patch snapshot changed before promotion')
    seen = set()
    for result in ordered:
        decision = result.get('parser_compatibility') or {}
        if decision.get('reason') != 'declared_patch' or decision.get('patch_digest') != fingerprint(patch):
            raise ValueError('Unverified protected parser receipt')
        refs = set(decision.get('hold', []))
        if not refs:
            continue
        if seen.intersection(refs) or refs.intersection(decision['parse'] + decision['reuse']):
            raise ValueError('Conflicting protected page disposition')
        if refs != {a['page_ref'] for a in decision['audit'] if a['decision'] == 'hold'}:
            raise ValueError('Missing HOLD audit')
        doc = receipt_document(ws, db, lot, result)
        actual = {p['page_ref']: fingerprint(p) for p in doc['pages'] if p['page_ref'] in refs}
        if actual != {ref: hold['pages'][ref]['page_digest'] for ref in refs}:
            raise ValueError('Protected page changed before promotion')
        seen.update(refs)
    if seen != set(hold['pages']):
        raise ValueError('Incomplete protected page scope')
    return _protected_identity_snapshot(db, lot)


def _protected_identity_snapshot(db, lot):
    # Compare persisted identity and validated clock values, not row ordering.
    ready = {(ref, ident): (ts, direction, time) for ref, ident, ts, direction, time in db.execute(
        """SELECT ref,entity_id,json_extract(payload,'$.event_ts'),
                  json_extract(payload,'$.event_kind'),json_extract(payload,'$.event_time_hhmm')
           FROM ready_projection WHERE lot=?""", (lot,))}
    sources = {tuple(r) for r in db.execute("SELECT id,ref,kind,origin,payload,active FROM sources WHERE lot=?", (lot,))}
    return ready, sources


def _check_hold_result(before, after, hold):
    ready, sources = before
    revised, revised_sources = after
    if (revised_sources != sources or any(revised.get(key) != value for key, value in ready.items())
            or len(revised) - len(ready) != hold['expected_ready_added']):
        raise ValueError('Protected parser patch changed sealed sources or Effective delivery identities')


def promote(ws, lot, root, inputs, run):
    tmp = staging(lot)
    with ws.transaction(write=True) as db:
        old = active(db, lot)
        results = {
            unit: json.loads(raw)["result"]
            for unit, raw in db.execute(
                "SELECT unit,result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
                (lot, STEP),
            )
        }
        if results.keys() != inputs.keys():
            raise ValueError("Parse incomplete, check failed checkpoints")
        ordered = [results[key] for key in inputs]
        hashes = {r["key"]: r["digest"] for r in ordered}
        if len(hashes) != len(inputs):
            raise ValueError("Duplicate document identity")
        revision = fingerprint([r["input"] for r in ordered])
        inventory = inventory_token(db, lot)
        generation = fingerprint([STEP, inventory, revision, hashes, run["parser_fingerprint"]])
        if (
            old["generation"] == generation
            and not db.execute("SELECT 1 FROM lots WHERE id=?", (tmp,)).fetchone()
        ):
            return old
        info = dict(
            storage="sqlite",
            extract_inventory=inventory,
            schema_version=1,
            stage="parsed",
            generation=generation,
            parser_revision=revision,
            document_hashes=hashes,
            parser=dict(
                run,
                document_fingerprints={r["key"]: r["input"] for r in ordered},
                input_fingerprint=revision,
            ),
        )
        if not old["generation"]:
            db.execute(
                "INSERT INTO lots VALUES(?,?,?,'pending')",
                (lot, dump(old), str(Path(root).resolve())),
            )
        patch = (run.get('parser_compatibility') or {}).get('patch') or {}
        hold = patch.get('hold')
        protected = _hold_snapshot(ws, db, lot, old, patch, ordered) if hold else None
        changed = [
            r
            for r in ordered
            if old["document_hashes"].get(r["key"]) != r["digest"]
            or db.execute(
                "SELECT 1 FROM documents WHERE lot=? AND id=?", (tmp, r["key"])
            ).fetchone()
        ]
        docs = [receipt_document(ws, db, lot, r) for r in track_progress(
            changed, total=len(changed), stage=f"Workspace | {lot} | verifica ricevute Parsed"
        )]
        # Verify can repair a damaged row even when the expected digest is unchanged.
        for r in changed:
            old["document_hashes"][r["key"]] = None
        ws._replace_parsed(db, lot, old, info, docs)
        if protected is not None:
            _check_hold_result(protected, _protected_identity_snapshot(db, lot), hold)
        for table in ("parsed_entities", "parsed_gaps", "pages", "documents"):
            db.execute(f"DELETE FROM {table} WHERE lot=?", (tmp,))
        db.execute("DELETE FROM lots WHERE id=?", (tmp,))
        return info
