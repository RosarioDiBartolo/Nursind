"""Atomic, explicitly approved bounded admission with scoped verified rollback."""
from contextlib import closing
import json
from pathlib import Path

from core.drive.io_json import write_json
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.store import Workspace
from core.workspace import global_parser_replay as replay
from core.workspace.documentary_additions import ORIGIN, sealed, verify, literal
from core.workspace.documentary_addition_proofs import check_current, prepare
from core.workspace.documentary_addition_storage import snapshot, restore, publish_scoped


def source_rows(db,lot,document):
    return [dict(r) for r in db.execute('select s.rowid,* from sources s where lot=? and ref in '
        '(select ref from pages where lot=? and doc=?) order by rowid',(lot,lot,document))]


def preservation(before, after, targets):
    old={e['id']:e for e in before['entities']};new={e['id']:e for e in after['entities']}
    if any(fingerprint(new.get(k))!=fingerprint(v) for k,v in old.items()): raise ValueError('documentary_existing_entity_changed')
    added=[e for k,e in new.items() if k not in old]
    if (len(added)!=len(targets) or {literal(e) for e in added}!=set(targets)
            or any(e['provenance']['origin']!=ORIGIN for e in added)):
        raise ValueError('documentary_effective_delta_mismatch')
    for key in ('geometry','integration_context','gaps','entity_revisions','observations','ai_review','manual_ai_overrides'):
        if fingerprint(before.get(key))!=fingerprint(after.get(key)): raise ValueError('documentary_existing_evidence_changed')
    return len(added)


def _restore_previous(db, backup):
    lot, document = backup['lot'], backup['document']
    db.executemany('delete from sources where id=?', [(i,) for i in backup['source_ids']])
    restore(db, lot, document, backup['before'])
    if (snapshot(db, lot, document) != backup['before']
            or source_rows(db, lot, document) != backup['prior_sources']):
        raise ValueError('documentary_rollback_verification_failed')


def apply_bundle(workspace, bundle, output, *, approve_digest, trial=False):
    verify(bundle)
    if approve_digest!=bundle['digest']: raise ValueError('documentary_explicit_digest_required')
    supplement = 'supplement' in bundle
    if trial and not supplement:
        raise ValueError('supplement_trial_only')
    ws=Workspace(workspace); lot=bundle['lot']
    journal = supplement and output is None
    if not trial and not journal:
        output = Path(output)
    count=bundle.get('expected_count',4)
    with progress_operation('Documentary admission | declared occurrences',total=count) as progress:
        progress.phase('Documentary admission | verify evidence and scope')
        if supplement:
            from core.workspace.documentary_supplement import prepare_supplement
            rebuilt = prepare_supplement(workspace, **bundle['supplement'])
        else:
            rebuilt=prepare(workspace,bundle['adjudication'],bundle['guard'],bundle['sources'],
            expected_count=count,document_key=bundle.get('document_key'))
        if rebuilt!=bundle: raise ValueError('documentary_prepared_bundle_changed')
        with ws.transaction(write=True) as db:
            check_current(db, bundle, supplement=supplement)
            ws._require_projection(db,lot)
            documents={ws._doc(db,lot,p['ref']) for p in bundle['pages']}
            if len(documents)!=1: raise ValueError('documentary_requires_one_document')
            document=documents.pop();before_snapshot=snapshot(db,lot,document)
            sources=source_rows(db,lot,document)
            duplicate_before={p['ref'].rsplit('#p',1)[0]:None for p in bundle.get('duplicate_guards',[])}
            duplicate_before={doc:(snapshot(db,lot,doc),source_rows(db,lot,doc)) for doc in duplicate_before}
            before={r['ref']:replay.unpack(r['payload']) for r in db.execute(
                'select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=?',(lot,document))}
            progress.phase('Documentary admission | compose exact additions',total=count)
            previous_states = {}
            if supplement:
                for target in bundle['pages']:
                    ref = target['ref']
                    previous_states[ref] = json.loads(db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(lot,ref)).fetchone()[0])
            ids=[]
            for payload in bundle['pages']:
                ids.append(ws._add_source(db,lot,payload['ref'],'history',ORIGIN,payload))
            after=ws._compose(db,lot,doc=document)
            targets={p['ref']:[(e['timestamp'][:10],e['timestamp'][11:16],e['direction']) for e in p['events']] for p in bundle['pages']}
            added=0
            for page in after['documents'][0]['pages']:
                ref=page['page_ref'];prior=before[ref]['page']
                if ref in targets: added+=preservation(prior,page,targets[ref])
                elif fingerprint(page)!=fingerprint(prior): raise ValueError('documentary_sibling_changed')
            if added!=count: raise ValueError('documentary_effective_count_mismatch')
            publish_scoped(ws,db,lot,after,targets,before_snapshot)
            final_snapshot=snapshot(db,lot,document)
            if supplement:
                from core.workspace.documentary_supplement import verify_delta
                verify_delta(lot, before_snapshot, final_snapshot, after, targets)
            for table,size in (('detail_projection',2),('explorer_projection',3),('ready_projection',3)):
                prior={tuple(r[:size]):r[size:] for r in before_snapshot[table]}
                current={tuple(r[:size]):r[size:] for r in final_snapshot[table]}
                if not prior.keys()<=current.keys(): raise ValueError('documentary_projection_row_lost')
                for key,value in prior.items():
                    mutable=key[1] in targets and table!='ready_projection' and (table!='explorer_projection' or key[2]=='effective')
                    if not mutable and current[key]!=value: raise ValueError('documentary_unselected_projection_changed')
                if table=='ready_projection' and len(current)-len(prior)!=count: raise ValueError('documentary_ready_delta_mismatch')
            if [r for r in source_rows(db,lot,document) if r['id'] not in ids]!=sources:
                raise ValueError('documentary_prior_sources_changed')
            if any((snapshot(db,lot,doc),source_rows(db,lot,doc))!=prior for doc,prior in duplicate_before.items()):
                raise ValueError('documentary_duplicate_document_changed')
            states=[]
            for ref in targets:
                row=json.loads(db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(lot,ref)).fetchone()[0])
                if supplement:
                    prior = previous_states[ref]
                    if any(row.get(k)!=prior.get(k) for k in ('history_scope','page_state','canonical_state','manual_reviewed','operational_queue_eligible')):
                        raise ValueError('supplement_state_changed')
                if row.get('history_scope')!='scoped_nonintersection' or row.get('manual_reviewed') or row.get('operational_queue_eligible'):
                    raise ValueError('documentary_false_review_or_clearance')
                states.append({k:row.get(k) for k in ('ref','page_state','canonical_state','history_scope','events','manual_reviewed','operational_queue_eligible')})
            backup=sealed(dict(schema='nursind.documentary_addition_backup.v1',lot=lot,document=document,
                revision=bundle['revision'],applied_revision=bundle['revision']+1,bundle_digest=bundle['digest'],
                source_ids=ids,prior_sources=sources,after_sources=source_rows(db,lot,document),before=before_snapshot,after=snapshot(db,lot,document)))
            if supplement:
                decoded = json.loads(json.dumps(backup, allow_nan=False))
                verify(decoded)
                if decoded != backup:
                    raise ValueError('supplement_backup_roundtrip')
            if journal:
                from core.workspace.documentary_supplement_journal import record, reverse
                progress.advance(count)
                progress.phase('Documentary supplement | verify transaction receipt', total=1)
                revision, receipt = record(ws, db, decoded, bundle['pages'][0]['ref'])
                if trial:
                    reverse(db, revision)
                    db.rollback()
                progress.advance()
            elif trial:
                progress.advance(count)
                progress.phase('Documentary supplement | verify selective rollback', total=1)
                _restore_previous(db, decoded)
                db.rollback()
                progress.advance()
                progress.finish(details=f'tested={count} restored=1 added=0 output=memory')
                return dict(status='TRIAL_VERIFIED', tested=count, added=0,
                            revision=bundle['revision'], bundle_digest=bundle['digest'])
            else:
                output.mkdir(parents=True,exist_ok=True)
                backup_path=output/'backup.json'
                if backup_path.exists(): raise ValueError('documentary_backup_already_exists')
                write_json(str(backup_path),backup)
                if supplement and json.loads(backup_path.read_bytes()) != backup:
                    raise ValueError('supplement_backup_readback')
                revision=ws._record(db,'verified_documentary_additions',lot,detail=dict(bundle=bundle['digest'],added=count,backup=backup['digest']))
                progress.advance(count)
        if journal:
            result = dict(status='TRIAL_VERIFIED' if trial else 'APPLIED',
                          revision=bundle['revision'] if trial else revision,
                          tested=count, added=0 if trial else count, removed=0,
                          changed_previous=0, bundle_digest=bundle['digest'], receipt=receipt['digest'])
            progress.finish(details=f"tested={count} added={result['added']} revision={result['revision']} "
                                    f"output={'memory' if trial else 'changes'}")
            return result
        report=dict(status='APPLIED',revision=revision,added=count,removed=0,changed_previous=0,source_ids=ids,
            backup=str(backup_path),states=states)
        try:
            write_json(str(output/'result.json'),report)
        except OSError as exc:
            raise RuntimeError(f'Documentary admission committed at revision {revision}, '
                               f'receipt failed, do not retry. Backup {backup_path}') from exc
        progress.finish(details=f'added={count} removed=0 previous_changed=0 revision={revision} report={output / "result.json"}')
    return report


def rollback(workspace, backup_path, *, expected_revision=None):
    backup=json.loads(Path(backup_path).read_bytes());verify(backup)
    if backup.get('schema')!='nursind.documentary_addition_backup.v1': raise ValueError('documentary_backup_invalid')
    ws=Workspace(workspace);lot=backup['lot'];document=backup['document']
    expected=backup['applied_revision'] if expected_revision is None else expected_revision
    if type(expected) is not int or expected<backup['applied_revision']: raise ValueError('documentary_rollback_revision_invalid')
    with progress_operation('Documentary rollback | exact scoped backup',total=1) as progress, ws.transaction(write=True) as db:
        if (ws._revision(db)!=expected or snapshot(db,lot,document)!=backup['after']):
            raise ValueError('documentary_rollback_snapshot_changed')
        current=source_rows(db,lot,document)
        if current!=backup['after_sources']:
            raise ValueError('documentary_rollback_sources_changed')
        _restore_previous(db, backup)
        revision=ws._record(db,'rollback_documentary_additions',lot,detail=dict(backup=backup['digest']))
        progress.advance();progress.finish(details=f'restored=1 revision={revision}')
    return dict(status='ROLLED_BACK',revision=revision)
