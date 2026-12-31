"""One reversible changes entry per supplement, committed with the new source."""
import json

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.documentary_addition_storage import snapshot, decode
from core.workspace.documentary_additions import sealed, verify
from core.workspace.documentary_supplement_evidence import require
from core.workspace.store import Workspace

ACTION = 'verified_documentary_additions'
SCHEMA = 'nursind.documentary_supplement_undo.v1'


def _read(db, revision):
    row = db.execute('select lot,source_id,detail from changes where revision=? and action=?',
                     (revision, ACTION)).fetchone()
    require(row is not None, 'missing_entry')
    receipt = json.loads(row[2])
    verify(receipt)
    require(receipt['schema'] == SCHEMA and receipt['revision'] == revision
            and receipt['lot'] == row[0] and receipt['source'] == row[1], 'receipt_binding')
    return receipt


def record(ws, db, backup, ref):
    """Keep only preimages of replaced rows and identifiers of inserted rows."""
    source, = backup['source_ids']
    before, after = backup['before'], backup['after']
    lot = backup['lot']
    old_ids = {row[2] for row in before['ready_projection'] if row[1] == ref}
    inserted = [row[2] for row in after['ready_projection'] if row[1] == ref and row[2] not in old_ids]
    detail, = [r for r in before['detail_projection'] if r[1] == ref]
    effective, = [r for r in before['explorer_projection'] if r[1:3] == [ref, 'effective']]
    receipt = sealed(dict(
        schema=SCHEMA, lot=lot, document=backup['document'], ref=ref,
        revision=backup['applied_revision'], source=source, bundle=backup['bundle_digest'],
        added=len(inserted), inserted=inserted, detail=detail[2], effective=effective[3:],
        document_keys=before['document_projection'],
        prior=fingerprint([before, backup['prior_sources']]),
        published=fingerprint([after, backup['after_sources']])))
    revision = ws._record(db, ACTION, lot, source, receipt)
    require(_read(db, revision) == receipt, 'receipt_readback')
    return revision, receipt


def _state(db, receipt):
    from core.workspace.documentary_addition_admission import source_rows
    scope = db, receipt['lot'], receipt['document']
    return fingerprint([snapshot(*scope), source_rows(*scope)])


def reverse(db, revision):
    receipt = _read(db, revision)
    require(_state(db, receipt) == receipt['published'], 'rollback_scope_changed')
    lot, ref = receipt['lot'], receipt['ref']
    db.execute('delete from sources where lot=? and ref=? and id=?', (lot, ref, receipt['source']))
    db.executemany('delete from ready_projection where lot=? and ref=? and entity_id=?',
                   [(lot, ref, entity) for entity in receipt['inserted']])
    raw, = decode([[receipt['detail']]])[0]
    db.execute('update detail_projection set payload=? where lot=? and ref=?', (raw, lot, ref))
    db.execute("update explorer_projection set payload=?,ready=?,open_gaps=?,ai_missing=?,"
               "period_eligible=? where lot=? and ref=? and stage='effective'",
               (*receipt['effective'], lot, ref))
    db.execute('delete from document_projection where lot=? and doc=?', (lot, receipt['document']))
    db.executemany('insert into document_projection values (?,?,?,?)', receipt['document_keys'])
    require(_state(db, receipt) == receipt['prior'], 'rollback_verification')
    return receipt


def rollback_supplement(workspace, revision, *, expected_revision):
    ws = Workspace(workspace)
    with progress_operation(f'Documentary supplement | restore revision={revision}', total=1) as op:
        with ws.transaction(write=True) as db:
            require(ws._revision(db) == expected_revision >= revision, 'rollback_revision')
            receipt = reverse(db, revision)
            restored = ws._record(db, 'rollback_documentary_additions', receipt['lot'],
                                  detail=dict(reverted=revision, receipt=receipt['digest']))
        op.advance()
        op.finish(details=f"restored={receipt['added']} revision={restored} output=changes")
        return dict(status='ROLLED_BACK', revision=restored)
