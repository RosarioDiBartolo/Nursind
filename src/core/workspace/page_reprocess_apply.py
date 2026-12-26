"""Explicit, asynchronous page reprocess apply with durable targeted preimage.

No caller-provided approval objects. A server-owned per-item visual receipt is
revalidated, then source-free eventless/rebind admission runs under the existing
Workspace/parser locks, exact revision CAS and scoped pending journal.
"""
import base64
import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from threading import RLock,Thread

from core.documents.checkpoint_runtime import resolve_document
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.drive.scan.inventory import location
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import file_digest,fingerprint
from core.pipeline.task_store import run_lease
from core.semantic.source import pending_path
from core.workspace import derived_page_admission as v3,derived_geometry_rebind as v4
from core.workspace.page_reprocess_review import seal_manual_review,APPROVAL
from core.workspace.parsed import active,inventory_token
from core.workspace.scoped_parser import _locks

SCHEMA='nursind.page_reprocess.apply.v1'
TARGET=('documents','pages','parsed_entities','parsed_gaps','ready_projection','detail_projection','explorer_projection','document_projection')
FULL_LOT=('lots','sources','detached_sources','checkpoint_lots','checkpoint_units','checkpoint_dependencies')
TERMINAL={'published','failed','recovery_required','restored'}


def require(ok,reason):
    if not ok:raise ValueError(reason)


def _durable(path,payload):
    path=Path(path);tmp=path.with_suffix(path.suffix+'.tmp')
    require(not tmp.exists(),'apply_staging_file_exists')
    with tmp.open('xb') as f:f.write(payload);f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)
    with path.open('r+b') as f:os.fsync(f.fileno())


def _json(path,value):
    _durable(path,json.dumps(value,ensure_ascii=False,indent=2).encode('utf-8'))


def _digest(rows):
    h=hashlib.sha256();count=0
    for row in rows:
        raw=json.dumps([{'blob':base64.b64encode(x).decode('ascii')} if isinstance(x,bytes) else x for x in row],ensure_ascii=False,separators=(',',':')).encode()
        h.update(len(raw).to_bytes(8,'big'));h.update(raw);count+=1
    return {'count':count,'sha256':h.hexdigest()}


def _target_query(table,lot,key):
    if table=='documents':return f'SELECT rowid,* FROM {table} WHERE lot=? AND id=? ORDER BY rowid',(lot,key)
    if table in ('pages','document_projection'):return f'SELECT rowid,* FROM {table} WHERE lot=? AND doc=? ORDER BY rowid',(lot,key)
    return f'SELECT t.rowid,t.* FROM {table} t WHERE t.lot=? AND t.ref IN (SELECT ref FROM pages p WHERE p.lot=t.lot AND p.doc=?) ORDER BY t.rowid',(lot,key)


def _rows_query(table,lot,key):
    if table in TARGET:return _target_query(table,lot,key)
    if table in FULL_LOT:return f'SELECT rowid,* FROM {table} WHERE {"id" if table=="lots" else "lot"}=? ORDER BY rowid',(lot,)
    if table=='metadata':return 'SELECT rowid,* FROM metadata ORDER BY rowid',()
    return 'SELECT rowid,* FROM changes WHERE revision=(SELECT value FROM metadata WHERE key=\'revision\') ORDER BY rowid',()


def _snapshot(db,lot,key,ref):
    """Full exact outside READY/source/manifest/projection digests, streamed."""
    outside={
        'ready':_digest(db.execute('SELECT rowid,lot,ref,entity_id,payload FROM ready_projection WHERE lot<>? OR ref<>? ORDER BY lot,ref,entity_id',(lot,ref))),
        'sources':_digest(db.execute('SELECT rowid,* FROM sources ORDER BY rowid')),
        'detached_sources':_digest(db.execute('SELECT rowid,* FROM detached_sources ORDER BY rowid')),
        'outside_lots':_digest(db.execute('SELECT rowid,* FROM lots WHERE id<>? ORDER BY id',(lot,))),
        'outside_document_projections':_digest(db.execute('SELECT rowid,* FROM document_projection WHERE lot<>? OR doc<>? ORDER BY lot,doc',(lot,key))),
        'outside_pages':_digest(db.execute('SELECT rowid,lot,ref,doc,number FROM pages WHERE lot<>? OR ref<>? ORDER BY lot,ref',(lot,ref))),
    }
    target={table:_digest(db.execute(*_target_query(table,lot,key))) for table in TARGET}
    lot_count=db.execute('SELECT count(*) FROM ready_projection WHERE lot=?',(lot,)).fetchone()[0]
    block=lot.split('/',1)[0]+'/'
    block_count=db.execute('SELECT count(*) FROM ready_projection WHERE lot>=? AND lot<?',(block,block+'\uffff')).fetchone()[0] if '/' in lot else lot_count
    ready={ident:json.loads(payload) for ident,payload in db.execute('SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=?',(lot,ref))}
    row=db.execute("SELECT payload FROM explorer_projection WHERE lot=? AND ref=? AND stage='effective'",(lot,ref)).fetchone()
    require(row is not None,'apply_target_projection_missing')
    return dict(outside=outside,target=target,lot_ready=lot_count,block_ready=block_count,ready=ready,delivery_review=bool(json.loads(row[0])['delivery_gap']))


def _backup(db,folder,lot,key,pointer):
    path=folder/'rows.sqlite';require(not path.exists(),'apply_backup_exists');receipts={}
    with closing(sqlite3.connect(path)) as dst:
        dst.execute('PRAGMA journal_mode=DELETE');dst.execute('PRAGMA synchronous=FULL')
        for table in (*TARGET,*FULL_LOT,'metadata','changes'):
            query,args=_rows_query(table,lot,key);cur=db.execute(query,args);columns=['__source_rowid',*[x[0] for x in cur.description[1:]]]
            dst.execute('CREATE TABLE "'+table+'" ('+','.join('"'+c+'"' for c in columns)+')')
            dst.executemany('INSERT INTO "'+table+'" VALUES ('+','.join('?'*len(columns))+')',cur)
            receipts[table]=_digest(dst.execute('SELECT * FROM "'+table+'" ORDER BY __source_rowid'))
            require(receipts[table]==_digest(db.execute(query,args)),'apply_backup_row_mismatch')
        dst.commit();require(dst.execute('PRAGMA integrity_check').fetchone()[0]=='ok','apply_backup_integrity')
    with path.open('r+b') as f:os.fsync(f.fileno())
    _durable(folder/'parsed-run_manifest.json',pointer.read_bytes())
    return dict(rows_sha256=file_digest(path),pointer_sha256=file_digest(folder/'parsed-run_manifest.json'),tables=receipts)


def _verify_backup(folder,receipt):
    require(file_digest(folder/'rows.sqlite')==receipt['backup']['rows_sha256'] and file_digest(folder/'parsed-run_manifest.json')==receipt['backup']['pointer_sha256'],'apply_backup_checksum')
    with closing(sqlite3.connect((folder/'rows.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        for table,expected in receipt['backup']['tables'].items():require(_digest(db.execute('SELECT * FROM "'+table+'" ORDER BY __source_rowid'))==expected,'apply_backup_row_checksum')


def _read_operator_receipt(manager,job,receipt,revision):
    require(isinstance(receipt,str) and bool(re.fullmatch('[a-f0-9]{64}',receipt)) and type(revision) is int,'apply_invalid_receipt_identity')
    folder=manager._folder(job);path=folder/f'approval-{receipt}.json';require(path.is_file(),'apply_approval_not_found')
    approval=v3.load_json(str(path));require(approval.get('schema')==APPROVAL and approval.get('job_id')==job and approval.get('expected_revision')==revision and approval.get('checksum')==receipt and fingerprint({k:v for k,v in approval.items() if k!='checksum'})==receipt,'apply_receipt_corrupt_or_stale')
    # Rebuild exact review and all user decisions under current source/revision.
    checked=seal_manual_review(manager,approval['decisions']);require(checked['receipt_id']==receipt,'apply_review_receipt_changed')
    proposal=v3.load_json(str(folder/'proposal.json'));require(proposal['checksum']==approval['proposal_sha256'] and fingerprint({k:v for k,v in proposal.items() if k!='checksum'})==proposal['checksum'],'apply_proposal_changed')
    return proposal,approval['approval']


def _commit(manager,folder,proposal,approval,receipt_id,progress):
    i=proposal['identity'];q=i['request'];root=manager.catalog.lots[q['lot']];lot=q['lot'];ref=q['ref'];rev=q['expected_revision'];ws=manager.workspace;pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    require(location(root)==(ws.path,lot),'apply_workspace_location')
    with _locks(ws,lot,root):
        require(not pending.exists(),'apply_pending_publication');recovery=load_approved(root,lot)
        with ws.transaction(write=True) as db:
            old=active(db,lot);require(ws._revision(db)==rev and v3.load_json(str(pointer))==old and old['extract_inventory']==inventory_token(db,lot),'apply_cas_stale')
            require_complete(db,lot);ws._require_projection(db,lot);key=ws._doc(db,lot,ref)
            require(not ws._sources(db,lot,key) and source_rows_match(db,lot,key,i),'apply_protected_sources')
            require(old['parser'].get('ocr_recovery_revision')==(fingerprint(recovery) if recovery else None),'apply_overlay_generation_changed')
            previous=ws._parsed_page(db,lot,ref);source=resolve_document(root,previous['page_record']['source_file_id'])
            progress('backup',15);before=_snapshot(db,lot,key,ref);backup=_backup(db,folder,lot,key,pointer)
            receipt=dict(schema=SCHEMA,job_id=folder.parent.name,approval_receipt_id=receipt_id,proposal_sha256=proposal['checksum'],lot=lot,ref=ref,key=key,revision=rev,old_generation=old['generation'],before=before,backup=backup)
            _json(folder/'preimage.json',dict(receipt,checksum=fingerprint(receipt)));_verify_backup(folder,receipt)
            progress('admission',45)
            if 'rebind' in approval:
                info,seal=v4._apply(ws,db,lot,old,root,proposal,approval,source,recovery)
            else:
                seal=v3._sealed(proposal,approval);info=v3._apply(ws,db,lot,old,root,seal,source,recovery)
            progress('verify',70);after=_snapshot(db,lot,key,ref);added=set(approval['events'])
            require(after['outside']==before['outside'] and set(after['ready'])==set(before['ready'])|added and all(after['ready'][k]==v for k,v in before['ready'].items()) and after['lot_ready']==before['lot_ready']+len(added) and after['block_ready']==before['block_ready']+len(added),'apply_exact_outside_or_READY_changed')
            require(load_approved(root,lot)==recovery and old['extract_inventory']==inventory_token(db,lot) and file_digest(source['document'])==i['raw'] and file_digest(source['pdf'])==i['source'],'apply_inputs_changed')
            v3._write_sidecar(root,seal);v3.verify_derived_receipts(root,info)
            _json(pending,dict(phase='scoped',old=old,new=info))
            post=dict(schema=SCHEMA,revision=rev+1,new_generation=info['generation'],manifest_sha256=fingerprint(info),before_sha256=fingerprint(receipt),after=after,added=len(added),rebound=len(approval.get('rebind',{})),review_delta=int(after['delivery_review'])-int(before['delivery_review']))
            # Durable expected poststate precedes the DB commit; verification after
            # commit checks actual revision/pointer, never treats this as a receipt alone.
            _json(folder/'expected-post.json',dict(post,checksum=fingerprint(post)))
        progress('pointer',92);_json(pointer,info);pending.unlink()
        with ws.transaction() as db:
            require(ws._revision(db)==rev+1 and active(db,lot)==info and v3.load_json(str(pointer))==info,'apply_committed_state_mismatch')
            from core.workspace.semantic_geometry import frozen_page_layout
            detail=ws._read_page(db,lot,ref)
            require(fingerprint(frozen_page_layout(v3.load_json(str(source['document'])),detail['parsed'],detail['page'],ref,q['page']))==fingerprint(proposal['layout']),'apply_committed_semantic_geometry_unverified')
        _json(folder/'published.json',dict(post,checksum=fingerprint(post)))
        return post


def source_rows_match(db,lot,key,identity):
    from core.workspace.protected_scoped_parser import source_rows_digest
    return source_rows_digest(db,lot,key)==identity['sources']


class PageReprocessApplies:
    def __init__(self,manager):
        self.manager=manager;self.running=set();self.lock=RLock()

    def _folder(self,job,receipt):
        require(isinstance(receipt,str) and bool(re.fullmatch('[a-f0-9]{64}',receipt)),'invalid_apply_receipt')
        return self.manager._folder(job)/f'apply-{receipt}'

    def get(self,job,receipt):
        folder=self._folder(job,receipt);path=folder/'status.json';require(path.is_file(),'unknown_apply')
        data=v3.load_json(str(path))
        if data['status']=='running' and (job,receipt) not in self.running:
            return dict(data,status='recovery_required',error='apply_interrupted_verify_journal')
        return data

    def start(self,request):
        require(set(request)=={'job_id','receipt_id','expected_revision'},'invalid_apply_request')
        job,receipt,rev=(request[k] for k in ('job_id','receipt_id','expected_revision'));folder=self._folder(job,receipt)
        with self.lock,self.manager.lock:
            if (folder/'status.json').is_file():
                stored=v3.load_json(str(self.manager._folder(job)/f'approval-{receipt}.json'))
                require(type(rev) is int and stored['expected_revision']==rev,'apply_existing_receipt_revision_mismatch')
                return self.get(job,receipt)
            require(not self.running and not self.manager.running,'page_reprocess_busy')
            proposal,approval=_read_operator_receipt(self.manager,job,receipt,rev)
            folder.mkdir(parents=True,exist_ok=False)
            state=dict(job_id=job,receipt_id=receipt,status='running',phase='queued',progress=0,publication='pending',summary=None,error=None)
            _json(folder/'status.json',state);self.running.add((job,receipt));self.manager.running.add('apply:'+job)
            Thread(target=self._worker,args=(folder,state,proposal,approval),daemon=True).start();return state

    def _worker(self,folder,state,proposal,approval):
        job,receipt=state['job_id'],state['receipt_id'];q=proposal['identity']['request'];root=self.manager.catalog.lots[q['lot']]
        def progress(phase,pct):
            nonlocal state
            state=dict(state,phase=phase,progress=pct);_json(folder/'status.json',state)
        try:
            with run_lease(self.manager.directory/'apply.lock'):
                # Check operator receipt again under application lease immediately before CAS.
                p,a=_read_operator_receipt(self.manager,job,receipt,q['expected_revision']);require(fingerprint(p)==fingerprint(proposal) and fingerprint(a)==fingerprint(approval),'apply_receipt_changed')
                post=_commit(self.manager,folder,p,a,receipt,progress)
                _json(folder/'status.json',dict(state,status='published',phase='complete',progress=100,publication='committed',summary={k:post[k] for k in ('revision','added','rebound','review_delta')}))
        except Exception as exc:
            # A committed pointer failure must never be shown as an ordinary retry.
            recovery=pending_path(root).exists() or (folder/'expected-post.json').exists()
            code=str(exc) if isinstance(exc,ValueError) and re.fullmatch('[A-Za-z_]+',str(exc)) else type(exc).__name__
            _json(folder/'status.json',dict(state,status='recovery_required' if recovery else 'failed',phase='stopped',publication='unverified' if recovery else 'shadow',error=code))
        finally:
            with self.lock,self.manager.lock:
                self.running.discard((job,receipt));self.manager.running.discard('apply:'+job)


def _preimage(folder):
    p=v3.load_json(str(folder/'preimage.json'));require(p.get('schema')==SCHEMA and fingerprint({k:v for k,v in p.items() if k!='checksum'})==p['checksum'],'apply_preimage_checksum');_verify_backup(folder,p);return p


def _expected(folder):
    p=v3.load_json(str(folder/'expected-post.json'));require(p.get('schema')==SCHEMA and fingerprint({k:v for k,v in p.items() if k!='checksum'})==p['checksum'],'apply_post_checksum');return p


def _restore(db,backup,lot,key):
    args=(lot,key)
    for table in ('detail_projection','ready_projection','explorer_projection','parsed_entities','parsed_gaps'):
        db.execute(f'DELETE FROM {table} WHERE lot=? AND ref IN (SELECT ref FROM pages p WHERE p.lot={table}.lot AND p.doc=?)',args)
    db.execute('DELETE FROM document_projection WHERE lot=? AND doc=?',args)
    for table,field in (('documents','id'),('pages','ref')):
        for row in backup.execute(f'SELECT * FROM {table} ORDER BY __source_rowid'):
            current=db.execute(f'SELECT rowid,* FROM {table} WHERE lot=? AND {field}=?',(lot,row[field])).fetchone()
            require(current is not None and tuple(current[:-1])==tuple(row[:-1]),'apply_rollback_stable_identity_changed')
            db.execute(f'UPDATE {table} SET payload=? WHERE lot=? AND {field}=?',(row['payload'],lot,row[field]))
    for table in TARGET:
        if table in ('documents','pages'):continue
        cur=backup.execute(f'SELECT * FROM {table} ORDER BY __source_rowid');cols=['rowid',*[r[0] for r in cur.description[1:]]]
        db.executemany(f'INSERT INTO {table} ('+','.join('"'+c+'"' for c in cols)+') VALUES ('+','.join('?'*len(cols))+')',cur)
    for table in TARGET:require(_digest(db.execute(*_target_query(table,lot,key)))==_digest(backup.execute(f'SELECT * FROM {table} ORDER BY __source_rowid')),'apply_rollback_row_mismatch')
    row=backup.execute('SELECT manifest,artifacts,projection_policy FROM lots WHERE id=?',(lot,)).fetchone();db.execute('UPDATE lots SET manifest=?,artifacts=?,projection_policy=? WHERE id=?',(*row,lot))


def rollback_local(manager,job,receipt_id):
    """Explicit local rollback, only when no later change has occurred. Not HTTP."""
    require(isinstance(receipt_id,str) and bool(re.fullmatch('[a-f0-9]{64}',receipt_id)),'apply_invalid_receipt')
    folder=manager._folder(job)/f'apply-{receipt_id}';pre=_preimage(folder);post=_expected(folder)
    require(pre['approval_receipt_id']==receipt_id and post['before_sha256']==fingerprint({k:v for k,v in pre.items() if k!='checksum'}),'apply_rollback_receipt_mismatch')
    lot,key,ref=pre['lot'],pre['key'],pre['ref'];root=manager.catalog.lots[lot];ws=manager.workspace;pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    with _locks(ws,lot,root):
        require(not pending.exists(),'apply_rollback_pending')
        with ws.transaction(write=True) as db,closing(sqlite3.connect((folder/'rows.sqlite').as_uri()+'?mode=ro',uri=True)) as backup:
            backup.row_factory=sqlite3.Row;manifest=active(db,lot)
            require(ws._revision(db)==post['revision'] and fingerprint(manifest)==post['manifest_sha256'] and v3.load_json(str(pointer))==manifest,'apply_rollback_cas')
            require(_snapshot(db,lot,key,ref)==post['after'],'apply_rollback_poststate_changed')
            _restore(db,backup,lot,key);require(_snapshot(db,lot,key,ref)==pre['before'],'apply_rollback_prestate_changed')
            revision=ws._record(db,'protected_page_reprocess_rollback',lot,detail=dict(ref=ref,receipt_id=receipt_id,previous=post['new_generation'],restored=pre['old_generation']))
            _json(pending,dict(phase='page_reprocess_rollback',job_id=job,receipt_id=receipt_id,from_generation=post['new_generation'],to_generation=pre['old_generation'],revision=revision))
        _durable(pointer,(folder/'parsed-run_manifest.json').read_bytes());pending.unlink()
    result=dict(job_id=job,receipt_id=receipt_id,status='restored',phase='complete',progress=100,publication='restored',summary={'revision':revision},error=None);_json(folder/'status.json',result);return result


def recover_local(manager,job,receipt_id):
    """Recover a pointer only after exact committed pre/post-state verification."""
    from core.workspace.scoped_parser import recover_scoped
    require(isinstance(receipt_id,str) and bool(re.fullmatch('[a-f0-9]{64}',receipt_id)),'apply_invalid_receipt')
    folder=manager._folder(job)/f'apply-{receipt_id}';pre=_preimage(folder);post=_expected(folder);lot,key,ref=pre['lot'],pre['key'],pre['ref'];root=manager.catalog.lots[lot];ws=manager.workspace;pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    if pending.exists() and v3.load_json(str(pending)).get('phase')=='page_reprocess_rollback':
        with _locks(ws,lot,root):
            journal=v3.load_json(str(pending));require(journal.get('job_id')==job and journal.get('receipt_id')==receipt_id,'apply_rollback_journal_identity')
            with ws.transaction() as db:
                current=active(db,lot);revision=ws._revision(db)
                if current['generation']==pre['old_generation'] and revision==journal['revision']:
                    require(_snapshot(db,lot,key,ref)==pre['before'],'apply_rollback_recovery_prestate');_durable(pointer,(folder/'parsed-run_manifest.json').read_bytes())
                elif current['generation']==post['new_generation'] and revision==journal['revision']-1:
                    require(_snapshot(db,lot,key,ref)==post['after'] and v3.load_json(str(pointer))==current,'apply_rollback_recovery_poststate')
                else:raise ValueError('apply_rollback_recovery_cas')
            pending.unlink()
        return {'status':'rollback_pointer_recovered','revision':revision}
    if pending.exists():
        journal=v3.load_json(str(pending))
        require(journal.get('phase')=='scoped' and journal.get('old',{}).get('generation')==pre['old_generation'] and journal.get('new',{}).get('generation')==post['new_generation'],'apply_publication_journal_identity')
        recover_scoped(root)
    with ws.transaction() as db:
        manifest=active(db,lot);revision=ws._revision(db)
        if revision==post['revision'] and fingerprint(manifest)==post['manifest_sha256'] and v3.load_json(str(pointer))==manifest:
            require(_snapshot(db,lot,key,ref)==post['after'],'apply_recovery_poststate')
            result=dict(job_id=job,receipt_id=receipt_id,status='published',phase='complete',progress=100,publication='committed',summary={k:post[k] for k in ('revision','added','rebound','review_delta')},error=None)
        elif revision==pre['revision'] and manifest['generation']==pre['old_generation'] and _snapshot(db,lot,key,ref)==pre['before']:
            result=dict(job_id=job,receipt_id=receipt_id,status='failed',phase='stopped',progress=0,publication='shadow',summary=None,error='apply_interrupted_rolled_back')
        else:raise ValueError('apply_recovery_cas')
    _json(folder/'status.json',result);return result
