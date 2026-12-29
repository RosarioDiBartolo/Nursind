"""Exercise the automatic rule only inside a fresh, disposable SQLite clone."""
from contextlib import closing
import json
from pathlib import Path
from uuid import uuid4

from core.pipeline.fingerprints import fingerprint
from core.workspace.automatic_split_proof import delta, local, require, validate
from core.workspace.documentary_additions import ORIGIN
from core.workspace.documentary_addition_admission import source_rows
from core.workspace.documentary_addition_storage import clone_document, publish_scoped, snapshot
from core.workspace.global_parser_replay import ro, unpack
from core.workspace.store import Workspace


def _check_rows(old, new, ref, added):
    for table, width in [('detail_projection', 2), ('explorer_projection', 3), ('ready_projection', 3)]:
        prior = {tuple(r[:width]): r[width:] for r in old[table]}
        current = {tuple(r[:width]): r[width:] for r in new[table]}
        extra = set()
        if table == 'ready_projection':
            target = [k for k in prior if k[1] == ref]
            require(len(target) == 6, 'prior_ready_count')
            extra = {(target[0][0], ref, e) for e in added}
        require(current.keys() == prior.keys() | extra and (table != 'ready_projection'
                or len(extra - prior.keys()) == 2), 'projection_scope')
        for key in prior:
            if key[1] == ref and (table == 'detail_projection' or
                                  (table == 'explorer_projection' and key[2] == 'effective')):
                continue
            require(prior[key] == current[key], 'projection_loss')


def _transaction(ws, db, request, packet):
    lot, ref = request['lot'], packet['ref']
    doc = ws._doc(db, lot, ref)
    before = local(db, request)
    ws._require_projection(db, lot)
    saved = snapshot(db, lot, doc)
    sources = source_rows(db, lot, doc)
    db.execute('savepoint automatic_copy')
    sid = ws._add_source(db, lot, ref, 'history', ORIGIN, packet)
    result = ws._compose(db, lot, doc=doc)
    document, = result['documents']
    for page in document['pages']:
        if page['page_ref'] != ref:
            prior = db.execute('select payload from detail_projection where lot=? and ref=?',
                               (lot, page['page_ref'])).fetchone()
            require(fingerprint(page) == fingerprint(unpack(prior[0])['page']), 'peer_changed')
    target, = [page for page in document['pages'] if page['page_ref'] == ref]
    closed = delta(before, target, packet)
    publish_scoped(ws, db, lot, result, {ref}, saved)
    expected = {e['id'] for e in target['entities'][-2:]}
    _check_rows(saved, snapshot(db, lot, doc), ref, expected)
    require([s for s in source_rows(db, lot, doc) if s['id'] != sid] == sources, 'prior_sources_changed')
    detail = db.execute('select payload from detail_projection where lot=? and ref=?', (lot, ref)).fetchone()
    require(fingerprint(unpack(detail[0])['page']) == fingerprint(target), 'detail_changed')
    row = json.loads(db.execute("select payload from explorer_projection where lot=? and ref=? "
                                "and stage='effective'", (lot, ref)).fetchone()[0])
    require(row['events'] == 8 and row['history_scope'] == 'scoped_nonintersection'
            and not row['manual_reviewed'] and row['page_state'] == 'REVIEW_REQUIRED', 'false_clearance')
    db.execute('rollback to automatic_copy')
    db.execute('release automatic_copy')
    require(snapshot(db, lot, doc) == saved and source_rows(db, lot, doc) == sources, 'rollback_failed')
    return dict(status='COPY_ROLLED_BACK', simulated_added=2, closed_on_copy=closed,
                state=row['page_state'], source=sid, preimage=fingerprint(saved))


def exercise(workspace, request, progress, output):
    path = Path(workspace).resolve()
    progress.phase('Automatic split | full inventory and evidence')
    with closing(ro(path)) as db:
        db.execute('BEGIN')
        packet = validate(db, request)
    progress.phase('Automatic split | clone one document')
    trial = output / f'{uuid4().hex}.sqlite'
    try:
        clone_document(path, trial, request['lot'], packet['ref'].rsplit('#p', 1)[0])
        ws = Workspace(trial)
        progress.phase('Automatic split | compare, compose and restore')
        with ws.transaction(write=True) as db, closing(ro(path)) as inventory:
            inventory.execute('BEGIN')
            require(validate(inventory, request) == packet, 'evidence_changed')
            result = _transaction(ws, db, request, packet)
        with ws.transaction() as db:
            local(db, request)
        with closing(ro(path)) as db:
            db.execute('BEGIN')
            validate(db, request)
        return result
    finally:
        trial.unlink(missing_ok=True)
