"""Atomic page-scoped documentary corrections. Originals and prior AI rows remain intact."""
import json
from pathlib import Path
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import compact_progress, progress_operation
from core.semantic.parser_compatibility import valid_run
from core.workspace.composition import canonical_views
from core.workspace.documentary_addition_storage import snapshot, restore, publish_scoped
from core.workspace.documentary_additions import sealed, verify
from core.workspace.documentary_correction_proof import (
    SCHEMA, NATIVE, ORIGIN, check_receipt, require, revisions, verify_result, native_bundle, native_revisions,
)
from core.workspace.page_state_storage import enabled, source_history, archive_history
from core.workspace.saved_coverage_audit import _population_case
from core.workspace.store import Workspace, dump


def _key(digest):
    return SCHEMA + ':' + digest


def _load(db, digest):
    row = db.execute('SELECT value FROM metadata WHERE key=?', (_key(digest),)).fetchone()
    if row:
        saved = json.loads(row[0])
        verify(saved)
        verify(saved['bundle'])
        require(saved['bundle']['digest'] == digest, 'receipt')
        return saved


def _guard(ws, db, lot, doc):
    return fingerprint([snapshot(db, lot, doc), ws._sources(db, lot, doc),
                        ws._baseline(db, lot, doc)[0]])


def _assert_after(ws, db, saved):
    b = saved['bundle']
    require(_guard(ws, db, b['lot'], saved['doc']) == saved['after_sha'], 'changed_since_apply')


def _native_scope(db, lot, doc, ref, digest, number):
    aliases = db.execute("""
        SELECT p.lot,p.ref FROM documents d JOIN pages p ON p.lot=d.lot AND p.doc=d.id
        WHERE json_extract(d.payload,'$.source_digest')=? AND p.number=?
    """, (digest, number))
    require([tuple(r) for r in aliases] == [(lot, ref)], 'native_alias')
    require(not source_history(db, lot, doc).get(None) and ref not in archive_history(db, lot, doc),
            'historical_hold')


def _native_receipt(ws, db, lot, ref):
    """Rebuild the proof from current SQLite rows. Caller holds the transaction."""
    doc = ws._doc(db, lot, ref)
    state = _state(db, lot, ref)
    require(state['page_state'] == 'READY' and state['page_state_reason'] == 'published_delivery'
            and state['published_delivery'] and state['events'] > 0
            and not state['review_history_present'] and not state.get('manual_reviewed')
            and not state.get('manual_classification') and not ws._sources(db, lot, doc), 'native_protected')
    _native_scope(db, lot, doc, ref, state['source_sha256'], state['page'])
    (document,), parsed = ws._baseline(db, lot, doc)
    parser = parsed['parser']
    require(valid_run(parser) and fingerprint(document) == parsed['document_hashes'][doc]
            and document['source_digest'] == state['source_sha256'], 'native_baseline')
    for sibling in document['pages']:
        origin = sibling['page_record']['parser_run']
        require(all(origin[k] == parser[k] for k in ('parser_version', 'parser_fingerprint'))
                and origin['run_id'], 'mixed_origin')
    item = dict(events=state['events'], state='READY', references=[dict(lot=lot)],
                native_bound=True, whole_month=True)
    result = _population_case(db, item, [((lot, ref), state)], require_native=True)
    require(result['status'] == 'proposal' and result['changes']
            and all(c['action'] == 'date' for c in result['changes']), 'native_month')
    page = _detail(db, lot, ref)
    require(fingerprint(page) == fingerprint(ws._page(ws._compose(db, lot, doc=doc), ref)),
            'stale_projection')
    return native_bundle(lot, page, result['changes'], parser, _guard(ws, db, lot, doc))


def prepare_native_correction(workspace, lot, ref, *, expected):
    """Return one sealed proposal. This never approves a receipt or writes a source."""
    ws = Workspace(workspace)
    with progress_operation(f'Native correction | inspect page | revision={expected}', total=1) as progress:
        progress.set_activity('checking native calendar, event anchors and document history')
        with compact_progress(), ws.transaction() as db:
            require(type(expected) is int and enabled(db), 'revision_or_policy')
            ws._check(db, expected)
            ws._require_projection(db, lot)
            proposal = _native_receipt(ws, db, lot, ref)
        progress.advance()
        progress.finish(details=f"PREPARED changes={len(proposal['actions'])} output=memory")
    return proposal


def _publish(ws, db, bundle, doc, items, page, before, prior):
    lot, ref = bundle['lot'], bundle['ref']
    ids = [ws._add_source(db, lot, ref, 'history', ORIGIN, item) for item in items]
    result = ws._compose(db, lot, doc=doc)
    def siblings(composed):
        return {p['page_ref']: fingerprint(p) for p in composed['documents'][0]['pages']
                if p['page_ref'] != ref}
    require(siblings(prior) == siblings(result), 'sibling_change')
    if 'workspace_revisions' not in prior['report']:
        require(all(s['kind'] == 'ai' or (s['kind'] == 'history' and
                    s['origin'] == 'documentary_verified' and
                    s['payload'].get('operation') == 'VERIFIED_DOCUMENTARY_ADDITIONS')
                    for s in ws._sources(db, lot, doc) if s['id'] not in ids),
                'missing_prior_revisions')
    old = prior['report'].get('workspace_revisions', [])
    ids_added = {item['revision_id'] for item in items}
    rows = result['report']['workspace_revisions']
    require([r for r in rows if r['revision_id'] not in ids_added] == old, 'prior_revisions')
    scoped = dict(documents=[dict(pages=[ws._page(result, ref)])],
                  report=dict(workspace_revisions=[r for r in rows if r['revision_id'] in ids_added]))
    verified = verify_result(bundle, page, scoped, items)
    publish_scoped(ws, db, lot, result, {ref}, before)
    current = snapshot(db, lot, doc)
    require([r for r in current['explorer_projection'] if r[2] == 'parsed']
            == [r for r in before['explorer_projection'] if r[2] == 'parsed'], 'parsed_changed')
    for table in ('detail_projection', 'explorer_projection', 'ready_projection'):
        require([r for r in before[table] if r[1] != ref] ==
                [r for r in current[table] if r[1] != ref], 'sibling_projection')
    published = _detail(db, lot, ref)
    require(fingerprint(published) == fingerprint(verified), 'published_page')
    expected_values = {e['id']: e['value'] for e in verified['entities']
                       if e['type'] == 'event' and not e.get('excluded')}
    ready = {ident: json.loads(raw) for ident, raw in db.execute(
        'SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=?', (lot, ref))}
    require(fingerprint(ready) == fingerprint(expected_values), 'ready_projection')
    row = _state(db, lot, ref)
    require(row['page_state'] in ('READY', 'REVIEW_REQUIRED')
            and not row.get('manual_reviewed') and not row.get('manual_classification')
            and row['review_history_present'] and row['events'] == len(bundle['printed']), 'published_state')
    return ids, row['page_state']


def _detail(db, lot, ref):
    raw = db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?', (lot, ref)).fetchone()
    return json.loads(zlib.decompress(raw[0]))['page']


def _state(db, lot, ref):
    row = db.execute("SELECT payload FROM explorer_projection WHERE lot=? AND ref=? AND stage='effective'",
                     (lot, ref)).fetchone()
    return json.loads(row[0])


def _apply(ws, db, b, expected):
    lot, ref, digest = b['lot'], b['ref'], b['digest']
    previous = _load(db, digest)
    if previous:
        require(not previous.get('rolled_back'), 'already_reverted')
        _assert_after(ws, db, previous)
        return dict(status='UNCHANGED', revision=ws._revision(db), count=0)
    require(type(expected) is int and enabled(db), 'revision_or_policy')
    ws._check(db, expected)
    ws._require_projection(db, lot)
    doc = ws._doc(db, lot, ref)
    documents, _ = ws._baseline(db, lot, doc)
    require(len(documents) == 1 and len(documents[0]['pages']) >= 1, 'single_document_only')
    if len(documents[0]['pages']) > 1:
        require(b.get('multipage') is True, 'multipage_approval')
    history = source_history(db, lot, doc)
    require(not history.get(None) and ref not in archive_history(db, lot, doc), 'historical_hold')
    sources = ws._sources(db, lot, doc)
    if not b.get('multipage'):
        require(all(s['kind'] == 'ai' and s['origin'] == 'ai' for s in sources), 'protected_sources')
    require(fingerprint(sources) == b['sources_sha']
            and all(s['ref'] and (s['ref'] != ref or (s['kind'], s['origin']) in
                    {('ai', 'ai'), ('history', 'documentary_verified')}) for s in sources), 'protected_sources')
    state = _state(db, lot, ref)
    require(not state.get('manual_reviewed') and not state.get('manual_classification')
            and state['page_state'] in ('READY', 'REVIEW_REQUIRED')
            and state['source_sha256'] == b['source_digest'], 'protected_state')
    before = snapshot(db, lot, doc)
    prior = ws._compose(db, lot, doc=doc)
    page = ws._page(prior, ref)
    require(fingerprint(page) == fingerprint(_detail(db, lot, ref)), 'stale_projection')
    view = canonical_views(documents)[ref]
    if b['schema'] == NATIVE:
        require(_native_receipt(ws, db, lot, ref) == b, 'native_receipt_changed')
        items = list(native_revisions(b, view))
    else:
        items = list(revisions(b, page, view))
    ids, state = _publish(ws, db, b, doc, items, page, before, prior)
    current = ws._sources(db, lot, doc)
    require(current[:len(sources)] == sources and [s['id'] for s in current[len(sources):]] == ids,
            'source_preservation')
    saved = sealed(dict(bundle=b, doc=doc, before=before, ids=ids,
                        after_sha=_guard(ws, db, lot, doc), revision=expected + 1))
    db.execute('INSERT INTO metadata(key,value) VALUES(?,?)', (_key(digest), dump(saved)))
    revision = ws._record(db, ORIGIN, lot, detail=dict(receipt=digest, ids=ids))
    return dict(status='APPLIED', revision=revision, count=len(ids), page_state=state)


def apply_correction(workspace, bundle, pdf, *, evidence, approved_digest, expected):
    """The caller supplies the digest independently approved for this visual receipt."""
    ws = Workspace(workspace)
    with progress_operation('Documentary correction | verify one register', total=1) as progress:
        progress.phase('Documentary correction | PDF and approved positions')
        check_receipt(bundle, approved_digest, Path(pdf), Path(evidence))
        progress.phase('Documentary correction | guard, recompose and publish')
        with ws.transaction(write=True) as db:
            report = _apply(ws, db, bundle, expected)
        progress.advance()
        progress.finish(details=f"{report['status']} changes={report['count']} revision={report['revision']}")
    return report


def apply_native_correction(workspace, bundle, *, approved_digest, expected):
    """Apply one explicitly approved receipt only after a reversible rehearsal."""
    ws = Workspace(workspace)
    with progress_operation(f'Native correction | revision={expected}', total=1) as progress:
        verify(bundle)
        require(type(expected) is int and bundle['schema'] == NATIVE
                and bundle['digest'] == approved_digest, 'approval')
        progress.phase('Native correction | transaction and rollback trial', total=1)
        progress.set_activity('waiting for the SQLite writer')
        with compact_progress(), ws.transaction(write=True) as db:
            ws._check(db, expected)
            progress.set_activity('rebuilding approved evidence and checking selective restoration')
            db.execute('SAVEPOINT native_trial')
            trial = _apply(ws, db, bundle, expected)
            if trial['status'] == 'APPLIED':
                restored = _rollback(ws, db, approved_digest, trial['revision'])
                require(restored['status'] == 'ROLLED_BACK', 'native_restore')
            db.execute('ROLLBACK TO native_trial')
            db.execute('RELEASE native_trial')
            if trial['status'] == 'APPLIED':
                lot = bundle['lot']
                require(_guard(ws, db, lot, ws._doc(db, lot, bundle['ref'])) == bundle['guard']
                        and not _load(db, approved_digest) and ws._revision(db) == expected, 'native_trial')
            progress.advance()
            progress.phase('Native correction | publish and verify one page', total=1)
            progress.set_activity('comparing published events and sibling projections')
            report = _apply(ws, db, bundle, expected)
            require(report == trial, 'native_trial_changed')
        progress.advance()
        progress.finish(details=f"{report['status']} changes={report['count']} revision={report['revision']}")
    return report


def _rollback(ws, db, digest, expected):
    saved = _load(db, digest)
    require(saved and type(expected) is int, 'unknown_receipt')
    if saved.get('rolled_back'):
        return dict(status='UNCHANGED', revision=ws._revision(db))
    ws._check(db, expected)
    b, doc = saved['bundle'], saved['doc']
    lot = b['lot']
    if b['schema'] == NATIVE:
        # A newer revision in a different document is safe. Sources, siblings and
        # every stored projection of this document must still match the receipt.
        require(enabled(db) and saved['revision'] <= expected, 'revision_or_policy')
        ws._require_projection(db, lot)
        _native_scope(db, lot, doc, b['ref'], b['source_digest'], b['page'])
    else:
        require(saved['revision'] == expected, 'intervening_revision')
    _assert_after(ws, db, saved)
    for ident in saved['ids']:
        cursor = db.execute('DELETE FROM sources WHERE id=? AND lot=? AND origin=? AND ref=?',
                            (ident, lot, ORIGIN, b['ref']))
        require(cursor.rowcount == 1, 'rollback_source')
    restore(db, lot, doc, saved['before'])
    require(snapshot(db, lot, doc) == saved['before']
            and fingerprint(ws._sources(db, lot, doc)) == b['sources_sha'], 'rollback_verify')
    if b['schema'] == NATIVE:
        require(_guard(ws, db, lot, doc) == b['guard'], 'native_restore')
    revision = ws._record(db, 'rollback_' + ORIGIN, lot, detail=dict(receipt=digest))
    saved.pop('digest')
    saved['rolled_back'] = revision
    db.execute('UPDATE metadata SET value=? WHERE key=?', (dump(sealed(saved)), _key(digest)))
    return dict(status='ROLLED_BACK', revision=revision)


def rollback_correction(workspace, digest, *, expected):
    ws = Workspace(workspace)
    with progress_operation('Documentary correction | guarded rollback', total=1) as progress:
        progress.set_activity('waiting for the SQLite writer')
        with ws.transaction(write=True) as db:
            progress.set_activity('checking document receipts and restoring original projections')
            report = _rollback(ws, db, digest, expected)
        progress.advance()
        progress.finish(details=f"{report['status']} revision={report['revision']}")
    return report
