"""Private document deltas. Only promotion changes the visible Workspace lot."""

import json
import zlib
from pathlib import Path

from core.drive.scan.inventory import location
from core.pipeline.fingerprints import fingerprint
from core.pipeline.completion import track_progress
from core.semantic.models import validate_document, event_pairing_status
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
    if stored.get('scoped_parser'):
        from core.workspace.scoped_parser import verify_scope_manifest
        verify_scope_manifest(stored)
        from core.workspace.derived_page_admission import verify_derived_receipts
        verify_derived_receipts(root,stored)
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


def _verified_date_page(page, proof, *, new):
    if (page['integration_context']['page'].get('source_mismatch')
            or page['integration_context']['page'].get('source_digest') != proof['source_digest']
            or page['diagnostics']['layout_revision'] != proof['layout_revision']):
        raise ValueError('Protected date-change source or layout changed')
    entities = {e['id']: e for e in page['entities']}
    for ident, expected in proof['events'].items():
        e = entities.get(ident)
        if (e is None or e['type'] != 'event' or e.get('excluded')
                or e['provenance']['origin'] != 'parser' or event_pairing_status(e) != 'READY'
                or fingerprint(e['anchor']) != expected['anchor_digest']
                or e['value']['event_ts'] != expected['new_ts' if new else 'old_ts']
                or e['value']['event_time_hhmm'] != expected['time']
                or e['value']['event_kind'] != expected['direction']):
            raise ValueError('Protected date-change entity proof mismatch')


def _effective_date_page(db, lot, ref):
    row = db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?', (lot, ref)).fetchone()
    if not row:
        raise ValueError('Missing protected Effective date-change page')
    return json.loads(zlib.decompress(row[0]))['page']


def _hold_snapshot(ws, db, lot, old, patch, ordered):
    """Check all explicit deferrals and capture the preserved delivery stream."""
    hold = patch['hold']
    if ws._revision(db) != hold['workspace_revision'] or old['generation'] != hold['generation']:
        raise ValueError('Protected parser patch snapshot changed before promotion')
    seen, seen_dates, seen_additions = set(), set(), set()
    date_proofs = hold.get('date_changes', {})
    addition_proofs = hold.get('additions', {})
    for result in ordered:
        decision = result.get('parser_compatibility') or {}
        if decision.get('reason') != 'declared_patch' or decision.get('patch_digest') != fingerprint(patch):
            raise ValueError('Unverified protected parser receipt')
        refs = set(decision.get('hold', []))
        date_refs = set(decision['parse']) & date_proofs.keys()
        addition_refs = set(decision['parse']) & addition_proofs.keys()
        if seen.intersection(refs) or refs.intersection(decision['parse'] + decision['reuse']):
            raise ValueError('Conflicting protected page disposition')
        if refs != {a['page_ref'] for a in decision['audit'] if a['decision'] == 'hold'}:
            raise ValueError('Missing HOLD audit')
        if seen_dates.intersection(date_refs) or date_refs - {
                a['page_ref'] for a in decision['audit'] if a['decision'] == 'parse'}:
            raise ValueError('Missing protected date-change parse audit')
        if seen_additions.intersection(addition_refs) or addition_refs - {
                a['page_ref'] for a in decision['audit'] if a['decision'] == 'parse'}:
            raise ValueError('Missing protected new READY parse audit')
        if refs or date_refs or addition_refs:
            doc = receipt_document(ws, db, lot, result)
            pages = {p['page_ref']: p for p in doc['pages']}
            actual = {ref: fingerprint(pages[ref]) for ref in refs}
            if actual != {ref: hold['pages'][ref]['page_digest'] for ref in refs}:
                raise ValueError('Protected page changed before promotion')
            for ref in date_refs:
                _verified_date_page(_effective_date_page(db, lot, ref), date_proofs[ref], new=False)
                _verified_date_page(pages[ref], date_proofs[ref], new=True)
            for ref in addition_refs:
                _verified_date_page(pages[ref], addition_proofs[ref], new=True)
        seen.update(refs)
        seen_dates.update(date_refs)
        seen_additions.update(addition_refs)
    if seen != set(hold['pages']) or seen_dates != set(date_proofs) or seen_additions != set(addition_proofs):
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
    expected = dict(ready)
    for ref, page in hold.get('date_changes', {}).items():
        for ident, proof in page['events'].items():
            key = (ref, ident)
            if ready.get(key) != (proof['old_ts'], proof['direction'], proof['time']):
                raise ValueError('Protected old date-change identity changed')
            expected[key] = (proof['new_ts'], proof['direction'], proof['time'])
    for ref,page in hold.get('additions',{}).items():
        for ident,proof in page['events'].items():
            key=(ref,ident)
            if key in ready:
                raise ValueError('Protected new READY identity already existed')
            expected[key]=(proof['new_ts'],proof['direction'],proof['time'])
    if (revised_sources != sources or any(revised.get(key) != value for key, value in expected.items())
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
            for proofs in (hold.get('date_changes', {}),hold.get('additions', {})):
                for ref, proof in proofs.items():
                    _verified_date_page(_effective_date_page(db, lot, ref), proof, new=True)
        for table in ("parsed_entities", "parsed_gaps", "pages", "documents"):
            db.execute(f"DELETE FROM {table} WHERE lot=?", (tmp,))
        db.execute("DELETE FROM lots WHERE id=?", (tmp,))
        return info
