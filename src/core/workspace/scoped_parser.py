"""Explicit additive, document-scoped D9 promotion (no lot parser relabel).

The immutable baseline checkpoint ledger remains the base Extract/Parse receipt;
scoped receipts are separate and only touched documents get a new parser run.
Ordinary lot Parse must not consume this mixed generation until an explicit
multi-origin migration is implemented. No fallback to a broad reparse.
"""
from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
import zlib

from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.documents.checkpoint_runtime import resolve_document
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.events.extraction.versioning import current_parser
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.task_store import run_lease
from core.semantic.input_coverage import verify_inputs
from core.semantic.models import validate_document
from core.semantic.parser_compatibility import plan_document, choose_patch, ADDITION_SELECTORS, valid_hold, valid_run
from core.semantic.source import parser_lock, pending_path
from core.workspace.parsed import active, inventory_token, _protected_identity_snapshot, _check_hold_result, _verified_date_page
from core.workspace.projection import build_document, identities, proof_document
from core.workspace.store import Workspace, dump

SCHEMA = 'nursind.scoped_parser_patch.v1'
METADATA_CONTRACT='nursind.parser_gap_proof_metadata.v1'

def metadata_scope(proof):
    return proof.get('contract')==METADATA_CONTRACT

def verify_metadata_scope(key,proof):
    refs=proof.get('metadata_proofs');reuse=proof.get('reuse');prior=proof.get('previous_scope')
    if (proof.get('parse')!=[] or proof.get('hold')!=[] or not isinstance(refs,dict) or not refs or not isinstance(reuse,list) or len(reuse)!=len(set(reuse)) or not set(refs)<=set(reuse)
            or not all(isinstance(v,str) and len(v)==64 for v in refs.values()) or not isinstance(proof.get('proof_digest'),str) or len(proof['proof_digest'])!=64 or not prior
            or any(r.rsplit('#p',1)[0]!=key for r in reuse)):
        raise ValueError('Corrupt metadata-only parser gap proof scope')
    earlier={ref for p in scope_history(prior) for ref in p['parse']}
    if set(refs)-earlier:raise ValueError('Metadata proof requires protected prior parser origin')


def _full_ready(db, lot):
    return {(r, e): json.loads(p) for r,e,p in db.execute(
        'SELECT ref,entity_id,payload FROM ready_projection WHERE lot=?', (lot,))}


def _page_projections(db, lot, refs):
    result = {}
    for ref in refs:
        detail = db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?', (lot,ref)).fetchone()
        rows = list(db.execute('SELECT stage,payload,ready,open_gaps,ai_missing,period_eligible FROM explorer_projection WHERE lot=? AND ref=? ORDER BY stage', (lot,ref)))
        if detail is None or len(rows) != 2:
            raise ValueError('Missing prior document projection')
        result[ref] = (detail[0], [tuple(row) for row in rows])
    return result


def _unchanged_projection(old, new):
    from core.workspace.canonical_page_state import sealed_projection_row

    old_detail,new_detail=(json.loads(zlib.decompress(x[0])) for x in (old,new))
    # The only tolerated schema drift is the newer, semantically empty field
    # on an untouched source-free page. Retain the exact previous bytes below.
    for value in (old_detail,new_detail):
        value['coverage'].setdefault('dismissed_manual_observations',0)
    def comparable(before, after):
        x,y=json.loads(before[1]),json.loads(after[1])
        if ('page_state_policy' in x)!=('page_state_policy' in y):
            x,y=sealed_projection_row(x,before[0]),sealed_projection_row(y,after[0])
        return (before[0],x,*before[2:])==(after[0],y,*after[2:])
    return (old_detail==new_detail and len(old[1])==len(new[1])
            and all(comparable(before,after) for before,after in zip(old[1],new[1])))


def _retain_projection_bytes(db, lot, before):
    after=_page_projections(db,lot,before)
    if any(not _unchanged_projection(value,after[ref]) for ref,value in before.items()):
        raise ValueError('Scoped patch changed an unselected page projection')
    for ref,(detail,rows) in before.items():
        db.execute('UPDATE detail_projection SET payload=? WHERE lot=? AND ref=?',(detail,lot,ref))
        db.executemany('UPDATE explorer_projection SET payload=?,ready=?,open_gaps=?,ai_missing=?,period_eligible=? WHERE lot=? AND ref=? AND stage=?',
                       ((*row[1:],lot,ref,row[0]) for row in rows))
    if _page_projections(db,lot,before)!=before:
        raise ValueError('Retained page projection bytes changed')



def scope_history(proof):
    """Newest to oldest, immutable disjoint page receipts. No relabel."""
    seen=set()
    while proof:
        refs=proof.get('parse',[])
        if (not refs and not metadata_scope(proof)) or len(refs)!=len(set(refs)) or seen.intersection(refs):
            raise ValueError('Overlapping scoped page origins')
        seen.update(refs)
        yield proof
        parent=proof.get('previous_scope')
        if parent is not None:
            if (not isinstance(parent,dict) or proof.get('previous_scope_digest')!=fingerprint(parent)
                    or proof.get('previous_digest')!=parent.get('digest')):
                raise ValueError('Corrupt scoped predecessor receipt')
        elif 'previous_scope_digest' in proof:
            raise ValueError('Missing scoped predecessor receipt')
        proof=parent


def scoped_page_proofs(info,key):
    return {ref:p for p in scope_history(info.get('scoped_parser',{}).get('documents',{}).get(key))
            for ref in p['parse']}


def append_scope(scope,key,receipt):
    prior=scope['documents'].get(key)
    if prior:
        if set(receipt['parse']).intersection(ref for p in scope_history(prior) for ref in p['parse']):
            raise ValueError('Target page already has a protected scoped origin')
        if receipt['previous_digest']!=prior['digest']:
            raise ValueError('Scoped predecessor document changed')
        receipt=dict(receipt,previous_scope=deepcopy(prior),previous_scope_digest=fingerprint(prior))
    scope['documents'][key]=receipt


def _scope_manifest(old, request, new_hashes):
    # Never overwrite the old global parser or its historical document inputs.
    scope = deepcopy(old.get('scoped_parser', {'schema': SCHEMA, 'documents': {}, 'base_generation': old['generation']}))
    for key, proof in request['documents'].items():
        if key in scope['documents']:
            raise ValueError('Document already has a scoped parser origin; migrate explicitly')
        scope['documents'][key] = dict(previous_generation=old['generation'], previous_digest=proof['previous_digest'],
            digest=proof['candidate_digest'], input_fingerprint=proof['input_fingerprint'], run=request['run'],
            patch=request['patch']['id'], parse=proof['parse'], reuse=proof['reuse'])
    scope.update(predecessor_generation=old['generation'], predecessor_parser_revision=old['parser_revision'])
    info = dict(old, document_hashes=new_hashes, scoped_parser=scope)
    info['parser_revision'] = fingerprint([old['parser_revision'], scope])
    info['generation'] = fingerprint([SCHEMA, old['generation'], info['parser_revision'], new_hashes])
    return info


def verify_scope_manifest(info):
    scope=info.get('scoped_parser')
    if scope is None:
        return
    if (scope.get('schema')!=SCHEMA or not scope.get('documents')
            or any(info['document_hashes'].get(key)!=proof['digest'] or not valid_run(proof['run'])
                   or (not proof['parse'] and not metadata_scope(proof)) or set(proof['parse']) & set(proof['reuse'])
                   or (proof.get('contract')=='nursind.scoped_parser_patch.v2' and
                       (not isinstance(proof.get('hold'),list) or set(proof['hold']) & (set(proof['parse'])|set(proof['reuse']))
                        or not isinstance(proof.get('proof_digest'),str) or len(proof['proof_digest'])!=64))
                   for key,proof in scope['documents'].items())
            or info['parser_revision']!=fingerprint([scope['predecessor_parser_revision'],scope])
            or info['generation']!=fingerprint([SCHEMA,scope['predecessor_generation'],info['parser_revision'],info['document_hashes']])):
        raise ValueError('Corrupt scoped parser manifest')
    for key,head in scope['documents'].items():
        for proof in scope_history(head):
            if (not valid_run(proof['run']) or set(proof['parse']) & set(proof['reuse'])
                    or any(ref.rsplit('#p',1)[0]!=key for ref in proof['parse']+proof['reuse']+proof.get('hold',[]))
                    or set(proof.get('hold',[])) & (set(proof['parse'])|set(proof['reuse']))
                    or not isinstance(proof['digest'],str)):
                raise ValueError('Corrupt historical scoped parser proof')
            if metadata_scope(proof):
                verify_metadata_scope(key,proof)
            if proof.get('contract') in {'nursind.page_reprocess.promotion.v1','nursind.page_reprocess.geometry_rebind.v1'}:
                from core.workspace.derived_page_admission import verify_manifest_receipt
                verify_manifest_receipt(key,proof)


def _validate_request(old, revision, request, candidates):
    if request.get('schema') != SCHEMA or request['revision'] != revision or request['generation'] != old['generation']:
        raise ValueError('Stale scoped patch snapshot')
    if old.get('storage') != 'sqlite' or not request['documents'] or set(candidates) != set(request['documents']):
        raise ValueError('Incomplete scoped patch document set')
    run = request['run']; patch = request['patch']; prior = old['parser']
    if patch.get('selector') not in ADDITION_SELECTORS or patch.get('scope') != 'page' or 'hold' in patch:
        raise ValueError('Scoped patch requires an explicit additive page selector')
    accepted, why = choose_patch([patch],prior,run)
    if not accepted:
        raise ValueError('Unverified scoped parser ancestry: '+str(why))
    descriptor = current_parser()
    if run['parser_fingerprint'] != fingerprint([descriptor,run['config']]):
        raise ValueError('Scoped replay does not match installed parser')
    refs = {ref for proof in request['documents'].values() for ref in proof['parse']}
    additions = request['additions']
    hold = dict(generation=old['generation'],workspace_revision=revision,pages={},
                expected_ready_added=sum(len(p['events']) for p in additions.values()),additions=additions)
    if refs != set(additions) or not valid_hold(hold):
        raise ValueError('Scoped replay must bind each changed page to exact additions')
    return hold


def _validate_document(ws, db, lot, old, request, doc, rows, recovery, root):
    key=doc['document_id']; proof=request['documents'][key]; prior=old['parser']; run=request['run']
    if key in old.get('scoped_parser', {}).get('documents', {}):
        raise ValueError('Scoped parser target has an already migrated origin')
    original=ws._baseline(db,lot,key,parsed=old)[0][0]
    if fingerprint(original)!=proof['previous_digest'] or fingerprint(doc)!=proof['candidate_digest']:
        raise ValueError('Scoped document hash mismatch')
    if old['document_hashes'][key]!=proof['previous_digest']:
        raise ValueError('Stale scoped document hash')
    validate_document(doc)
    previous={p['page_ref']:p for p in original['pages']}; current={p['page_ref']:p for p in doc['pages']}
    if previous.keys()!=current.keys() or set(proof['parse']) & set(proof['reuse']):
        raise ValueError('Scoped candidate page coverage mismatch')
    # Conservative first release: target documents containing revision sources
    # or existing OCR overlay require a separate migration proof, never detach.
    if ws._sources(db,lot,key):
        raise ValueError('Scoped target document contains integrations; explicit migration required')
    file_id=original['pages'][0]['page_record']['source_file_id']
    if file_id in recovery:
        raise ValueError('Scoped target document has approved OCR overlay')
    row=rows[file_id]; source=resolve_document(root,file_id)
    raw=Path(source['document'])
    payload=load_json(str(raw)); source_sha=source['source_sha256']
    if (file_digest(source['pdf'])!=source_sha or payload['extraction']['source_sha256']!=source_sha
            or original['source_digest']!=source_sha or doc['source_digest']!=source_sha):
        raise ValueError('Scoped source PDF changed')
    plan=plan_document(patch=request['patch'],prior=prior,current=run,manifest=old,doc=original,payload=payload,
                       row=row,input_dir=str(root/'documents'))
    if (plan['reason']!='declared_patch' or plan['parse']!=proof['parse'] or plan['reuse']!=proof['reuse']
            or plan['input_fingerprint']!=proof['input_fingerprint']):
        raise ValueError('Scoped exact ancestry/Extract/impact mismatch: '+plan['reason'])
    for ref in proof['reuse']:
        if fingerprint(previous[ref])!=fingerprint(current[ref]):
            raise ValueError('Retained page changed')
    for ref in proof['parse']:
        p=current[ref]; origin=p['page_record'].get('parser_run',{})
        if any(origin.get(k)!=run[k] for k in ('parser_version','parser_fingerprint','run_id')):
            raise ValueError('Scoped candidate parser provenance changed')
        # Additive-only: no previous events or gaps may be removed by this path.
        if any(e['type']=='event' for e in previous[ref]['entities']) or previous[ref]['gaps']:
            raise ValueError('Scoped changed page already contains entities or gaps')
        addition=request['additions'][ref]
        old_page=previous[ref]['integration_context']['page']
        if (old_page.get('source_mismatch') or old_page.get('source_digest')!=addition['source_digest']
                or previous[ref]['diagnostics']['layout_revision']!=addition['layout_revision']
                or {e['id'] for e in p['entities'] if e['type']=='event'}!=set(addition['events'])):
            raise ValueError('Scoped candidate contains unapproved events or mismatched prior source proof')
        _verified_date_page(p,addition,new=True)
    return original


def _apply(ws, db, lot, root, old, request, candidates, rows, recovery, hold):
    before=_protected_identity_snapshot(db,lot); full=_full_ready(db,lot)
    if fingerprint(sorted(before[1]))!=request['source_digest']:
        raise ValueError('Scoped source history changed')
    if fingerprint(sorted(full.items()))!=request['ready_digest']:
        raise ValueError('Scoped READY baseline changed')
    new_hashes=dict(old['document_hashes']); originals={}; prior_projections={}
    for key,doc in candidates.items():
        if doc['document_id']!=key:
            raise ValueError('Scoped document key mismatch')
        originals[key]=_validate_document(ws,db,lot,old,request,doc,rows,recovery,root)
        prior_projections.update(_page_projections(db,lot,request['documents'][key]['reuse']))
        new_hashes[key]=fingerprint(doc)
    info=_scope_manifest(old,request,new_hashes)
    for key,doc in candidates.items():
        for table in ('detail_projection','ready_projection','explorer_projection','parsed_entities','parsed_gaps'):
            db.execute(f'DELETE FROM {table} WHERE lot=? AND ref IN (SELECT ref FROM pages WHERE lot=? AND doc=?)',(lot,lot,key))
        db.execute('DELETE FROM document_projection WHERE lot=? AND doc=?',(lot,key))
        db.execute('DELETE FROM pages WHERE lot=? AND doc=?',(lot,key))
        db.execute('DELETE FROM documents WHERE lot=? AND id=?',(lot,key))
        ws._insert_baseline(db,lot,[doc])
        projected=build_document(lot,doc,dict(info,document_hashes={key:new_hashes[key]}),[])
        ws._write_projection(db,lot,projected,identities(new_hashes[key],[],proof_packets=proof_document(info,key)))
    after=_protected_identity_snapshot(db,lot)
    _check_hold_result(before,after,hold)
    revised=_full_ready(db,lot)
    if any(revised.get(key)!=value for key,value in full.items()):
        raise ValueError('Scoped patch changed a prior full READY payload')
    _retain_projection_bytes(db,lot,prior_projections)
    for ref, proof in hold['additions'].items():
        page=json.loads(zlib.decompress(db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()[0]))['page']
        _verified_date_page(page,proof,new=True)
    db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump(info),lot))
    ws._record(db,'scoped_parser_patch',lot,detail={'previous':old['generation'],'generation':info['generation'], 'documents':sorted(candidates),'added':hold['expected_ready_added']})
    return info


@contextmanager
def _locks(ws, lot, root):
    lock=ws.path.with_name(ws.path.name+'.locks')/(fingerprint(lot)+'.lock')
    with run_lease(lock),run_lease(parser_lock(root)):
        yield


def promote_scoped(root, request, candidates):
    """Explicit local admission; the caller must supply independently sealed candidates.

    This API never runs OCR/Parse and never modifies Extract. No broad fallback.
    A pending receipt survives interruption and `recover_scoped` repairs only
    the tiny pointer, never repeats a committed document update.
    """
    root=Path(root).resolve(); path,lot=location(root); ws=Workspace(path)
    pointer=root/'parsed/run_manifest.json'; pending=pending_path(root)
    with _locks(ws,lot,root):
        if pending.exists():
            raise ValueError('Pending parser publication; recover before scoped promotion')
        rows={r['file_id']:r for r in verify_inputs(root,check_files=False)}
        recovery=load_approved(root,lot)
        with ws.transaction(write=True) as db:
            old=active(db,lot); revision=ws._revision(db)
            if load_json(str(pointer))!=old or old['extract_inventory']!=inventory_token(db,lot):
                raise ValueError('Scoped baseline pointer or Extract inventory changed')
            require_complete(db,lot)
            if old['parser'].get('ocr_recovery_revision')!=(fingerprint(recovery) if recovery else None):
                raise ValueError('Scoped OCR overlay generation changed')
            hold=_validate_request(old,revision,request,candidates)
            info=_apply(ws,db,lot,root,old,request,candidates,rows,recovery,hold)
            if (load_approved(root,lot)!=recovery or old['extract_inventory']!=inventory_token(db,lot)):
                raise ValueError('Scoped inputs changed during promotion')
            write_json(str(pending),dict(phase='scoped',old=old,new=info))
        write_json(str(pointer),info)
        pending.unlink()
        return info


def recover_scoped(root):
    root=Path(root).resolve(); path,lot=location(root);ws=Workspace(path)
    pointer=root/'parsed/run_manifest.json'; pending=pending_path(root)
    with _locks(ws,lot,root):
        journal=load_json(str(pending))
        if journal.get('phase')!='scoped':
            raise ValueError('Not a scoped publication journal')
        with ws.transaction() as db:
            stored=active(db,lot); pointed=load_json(str(pointer))
            if stored not in (journal['old'],journal['new']) or pointed not in (journal['old'],journal['new']):
                raise ValueError('Scoped publication recovery identity mismatch')
            if stored==journal['old'] and pointed!=stored:
                raise ValueError('Scoped pointer advanced without committed database')
            if stored==journal['new']:
                from core.workspace.derived_page_admission import verify_derived_receipts
                verify_derived_receipts(root,stored)
                for key in stored['scoped_parser']['documents']:
                    doc=ws._baseline(db,lot,key,parsed=stored)[0][0]
                    if fingerprint(doc)!=stored['document_hashes'][key]:
                        raise ValueError('Scoped recovery document digest mismatch')
        write_json(str(pointer),stored); pending.unlink(); return stored
