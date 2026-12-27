"""Analyze Documents regional evidence adapter. No operational publication."""
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.expected_punch_gaps import producer, snapshot_revision
from core.workspace.geometry_recovery import need, page_from, predecessor, read_db, seal, verify, write
from core.workspace.geometry_recovery_high import GATES, FAMILIES
from core.workspace.orientation_binding import prove, local_plan, policy as binding_policy
from core.workspace.orientation_recovery import one, policy as pilot_policy
from core.documents.ocr_recovery_reader import CellReader

SCHEMA='nursind.analysis_recovery.orientation.v1'
BLOCKS=('Blocco 1','Blocco 2-input')
PRIOR_ROOTS=('default-geometry-subset-rev3361','high-confidence-geometry-full-rev3361','high-confidence-geometry-pilot-rev3359')
MAX_PAGES=400


def policy():
    return fingerprint([SCHEMA,binding_policy(),pilot_policy(),file_digest(Path(__file__))])


def strict(row):
    gates=row.get('gates',{})
    return (set(gates)==GATES and gates['known_rotation'] is False
            and all(v is True for k,v in gates.items() if k!='known_rotation') and row.get('family') in FAMILIES
            and row.get('rotation_ccw') is None)


def source_paths(runs_root):
    root=Path(runs_root)/'diagnostics'
    for name in PRIOR_ROOTS:
        yield from sorted((root/name/'regions').glob('*.json'))
    orientation=root/'adaptive-coverage-20261226/d12-orientation-proof'
    for folder in ('local-pilot','local-pilot-installed'):
        yield from sorted((orientation/folder/'regions').glob('*.json'))
    for block in BLOCKS:
        yield from sorted((root/'adaptive-coverage-20261226/d12-analysis-recovery'/block/'regions').glob('*.json'))


def normalized(receipt,path):
    """Preserve raw sealed proof; never imply that OCR agreement is ground truth."""
    verify(receipt)
    need(receipt.get('schema') in ('nursind.geometry_recovery.v1','nursind.geometry_recovery.high_malformed.v1','nursind.orientation_recovery_pilot.v1'),'analysis_receipt_schema')
    if 'region' in receipt:
        region=receipt['region'];task=region['task'];i=task['identity']
        pred=region['predecessor'];evidence=receipt['result'];gaps=[dict(gap_id=task['gap_id'],gap_sha256=task['gap_sha256'])]
    else:
        task=receipt['task'];i=task['identity'];pred=i['predecessor'];evidence=receipt.get('proposal',{'error':receipt.get('error'),'approval_required':True});gaps=task['geometry_gaps']
    need(fingerprint(i)==task['task_id'],'analysis_receipt_identity')
    return dict(page_ref=i['ref'],lot=i['lot'],source_digest=i['source_digest'],layout_revision=i['layout_revision'],
                page_sha=i.get('effective_sha256',i.get('page_sha')),predecessor=pred,
                region=dict(bbox=i['bbox'],bbox_normalized=receipt.get('bbox_normalized',task.get('triage_row',{}).get('bbox_normalized')),word_indices=i['word_indices'],page_no=i['page_no'],task_id=task['task_id']),
                status=receipt.get('status','proposal'),receipt_sha256=receipt['checksum'],file_sha256=file_digest(path),
                receipt_file=str(path),evidence=evidence,reason_codes=['suspected_unrecognized_punch'],
                expected_gaps=gaps,publication='none')


def iter_recovery_receipts(*,block,runs_root,revision):
    """Read immutable receipts; consumer revalidates exact current page/predecessor."""
    need(block in BLOCKS and type(revision) is int,'analysis_scope')
    seen=set()
    for path in source_paths(runs_root):
        receipt=normalized(json.loads(path.read_bytes()),path)
        if receipt['lot'].startswith(block+'/') and receipt['receipt_sha256'] not in seen:
            seen.add(receipt['receipt_sha256'])
            yield receipt


def collision(a,b):
    if (a['source_digest'],a['layout_revision'],a['region']['page_no']) != (b['source_digest'],b['layout_revision'],b['region']['page_no']):
        return False
    if set(a['region']['word_indices']) & set(b['region']['word_indices']):return True
    x,y=a['region']['bbox'],b['region']['bbox']
    return min(x[2],y[2])>max(x[0],y[0]) and min(x[3],y[3])>max(x[1],y[1])


def scope_rows(triage,block):
    groups=defaultdict(list)
    for row in triage['records']:
        if strict(row) and row['lot'].startswith(block+'/'):
            groups[(row['lot'],row['ref'])].append(row)
    return sorted(groups.items(),key=lambda i:fingerprint(i[0]))


def changed_scope(db, historical_revision, revision):
    changes=list(db.execute('SELECT revision,action,lot,source_id,detail FROM changes WHERE revision>? AND revision<=? ORDER BY revision',(historical_revision,revision)))
    need(len(changes)==revision-historical_revision and all(row[0]==historical_revision+k+1 and row[2] for k,row in enumerate(changes)),'analysis_unknown_revision_scope')
    lots=set();docs=set();deleted={}
    for _,action,lot,sid,raw in changes:
        detail=json.loads(raw)
        if action=='delete_manual_source' and sid and detail.get('ref'):
            deleted[(lot,sid)]=detail['ref']
    for _,action,lot,sid,raw in changes:
        detail=json.loads(raw);refs=set()
        if action in ('manual_evidence','event_revision','delete_manual_source','proof_bound_visual_create','protected_derived_page_reprocess'):
            if detail.get('ref'):refs.add(detail['ref'])
            if sid:
                actual=db.execute('SELECT lot,ref FROM sources WHERE id=?',(sid,)).fetchone()
                if actual and actual[0]==lot:refs.add(actual[1])
                elif (lot,sid) in deleted:refs.add(deleted[(lot,sid)])
            if len(refs)==1:
                ref=next(iter(refs));row=db.execute('SELECT doc FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
                if row:
                    docs.add((lot,row[0]));continue
        lots.add(lot)
    return lots,docs


def build(workspace,cache,cache_sha,census,census_sha,triage_path,triage_sha,block,revision,out,*,offset=0,limit=MAX_PAGES):
    need(block in BLOCKS and type(offset) is int and offset>=0 and type(limit) is int and 1<=limit<=MAX_PAGES,'analysis_scope')
    need(file_digest(cache)==cache_sha and file_digest(census)==census_sha and file_digest(triage_path)==triage_sha,'analysis_input_seal')
    triage=verify(json.loads(Path(triage_path).read_bytes()))
    groups=scope_rows(triage,block)
    scope=groups[offset:offset+limit]
    previous=[r for b in BLOCKS for r in iter_recovery_receipts(block=b,runs_root=Path(workspace).resolve().parent,revision=revision)]
    counts=Counter();records=[];holds=[]
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
        db.execute('BEGIN')
        need(snapshot_revision(db)==revision and revision>=triage['revision'],'analysis_revision')
        md=dict(index.execute('SELECT key,value FROM metadata'))
        need(md['producer']==producer() and md['revision']==str(revision),'analysis_cache_stale')
        changed,changed_docs=changed_scope(db,triage['revision'],revision)
        for (lot,ref),rows in scope:
            def hold_all(reason):
                for row in rows:holds.append(dict(lot=lot,ref=ref,triage_row_sha256=fingerprint(row),status=reason))
                counts[reason]+=len(rows)
            if lot in changed:hold_all('HOLD_CHANGED_LOT');continue
            current_doc=db.execute('SELECT doc FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            if not current_doc or (lot,current_doc[0]) in changed_docs:hold_all('HOLD_CHANGED_DOCUMENT');continue
            page=page_from(db,lot,ref);sha=fingerprint(page)
            if any(row['effective_page_sha256']!=sha for row in rows):hold_all('HOLD_CHANGED_PAGE');continue
            raw=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            old=history.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            if not raw or not old or raw[0]!=sha:hold_all('HOLD_EXACT_CACHE');continue
            proof=prove(workspace,db,lot,page)
            if proof['rotation_ccw_resolved']!=0:hold_all(proof['status']);continue
            try:
                local=local_plan(workspace,db,lot,page,proof,json.loads(raw[1]),json.loads(old[0]),high_records=rows)
            except (ValueError,TypeError,KeyError,OSError) as exc:
                hold_all('HOLD_EXACT_REGION_'+type(exc).__name__);continue
            chosen={t['high_triage_sha256']:t for t in local['tasks'] if t['status']=='queued_high_rotation_bound'}
            pred=predecessor(db,lot,ref);layout=page['integration_context']['spatial_context']
            for row in rows:
                rs=fingerprint(row);task=chosen.get(rs)
                if not task:
                    matches=[t for t in local['tasks'] if t['identity']['word_indices']==row['word_indices']]
                    reason=matches[0]['status'] if len(matches)==1 else 'HOLD_EXACT_REGION'
                    holds.append(dict(lot=lot,ref=ref,triage_row_sha256=rs,status=reason));counts[reason]+=1;continue
                region=dict(task=task,orientation=proof,predecessor=pred)
                i=task['identity'];bbox=i['bbox'];norm=[bbox[0]/layout['width'],bbox[1]/layout['height'],bbox[2]/layout['width'],bbox[3]/layout['height']]
                key=dict(source_digest=i['source_digest'],layout_revision=i['layout_revision'],region=dict(page_no=i['page_no'],bbox=bbox,word_indices=i['word_indices']))
                prior=[p for p in previous if collision(key,p)]
                exact=[p for p in prior if p['region']['task_id']==task['task_id'] and p['page_sha']==sha and p['predecessor']==pred
                       and p['region']['bbox']==bbox and p['region']['word_indices']==i['word_indices']]
                own_checkpoint=out/'regions'/(task['task_id']+'.json')
                own_exact=bool(prior and len(exact)==len(prior) and all(Path(p['receipt_file']).resolve()==own_checkpoint.resolve() for p in prior))
                if prior and not own_exact:
                    reason='REUSE_EXACT_RECEIPT' if exact else 'HOLD_PRIOR_PHYSICAL_OVERLAP'
                    holds.append(dict(lot=lot,ref=ref,triage_row_sha256=rs,status=reason,prior_receipts=[p['receipt_sha256'] for p in prior]))
                    counts[reason]+=1;continue
                # A region may overlap another candidate in this batch: do not
                # spend OCR twice or imply a different gap has been closed.
                if any(collision(key,r['key']) for r in records):
                    holds.append(dict(lot=lot,ref=ref,triage_row_sha256=rs,status='HOLD_OVERLAPPING_NEW_ROI'));counts['HOLD_OVERLAPPING_NEW_ROI']+=1;continue
                records.append(dict(region=region,key=key,bbox_normalized=norm,triage_row_sha256=rs,
                                    expected_gaps=[dict(gap_id=task['gap_id'],gap_sha256=task['gap_sha256'])]))
                counts['queued']+=1
            if (len(records)+len(holds))%20==0:print(f'Orientation {block}: {len(records)} queued, {len(holds)} HOLD',flush=True)
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'analysis_revision_changed')
    need(len(records)+len(holds)==sum(len(r) for _,r in scope),'analysis_scope_count_mismatch')
    return seal(dict(schema=SCHEMA,policy=policy(),block=block,workspace_revision=revision,cache_sha256=cache_sha,census_sha256=census_sha,
                     triage_sha256=triage_sha,offset=offset,limit=limit,total_pages=len(groups),total_rows=sum(len(r) for _,r in groups),
                     counts=dict(counts),records=records,holds=holds,changed_lots=sorted(changed),changed_documents=sorted([list(d) for d in changed_docs]),publication='none'))


def execute(workspace,plan,out,*,reader=None,max_new=500):
    verify(plan)
    need(plan['schema']==SCHEMA and plan['policy']==policy() and type(max_new) is int and 1<=max_new<=500,'analysis_plan_invalid')
    start=monotonic();reader=reader or CellReader();counts=Counter();entries=[]
    with run_lease(out/'analysis-recovery.lock'):
        for entry in plan['records']:
            region=entry['region'];i=region['task']['identity'];tid=region['task']['task_id'];path=out/'regions'/(tid+'.json')
            with closing(read_db(workspace)) as db:
                db.execute('BEGIN')
                need(snapshot_revision(db)==plan['workspace_revision'],'analysis_workspace_changed')
                need(fingerprint(page_from(db,i['lot'],i['ref']))==i['effective_sha256'] and predecessor(db,i['lot'],i['ref'])==region['predecessor'],'analysis_predecessor_changed')
                if path.exists():
                    receipt=verify(json.loads(path.read_bytes()))
                    need(receipt['region']==region and receipt['policy']==pilot_policy(),'analysis_checkpoint_changed')
                    counts['checkpoint_reused']+=1
                elif counts['new_reads']>=max_new:
                    counts['deferred_budget']+=1;continue
                else:
                    try:
                        receipt=one(region,workspace,db,reader)
                    except (ValueError,OSError,RuntimeError,ImportError) as exc:
                        if getattr(reader,'engine_error',None):raise
                        receipt=seal(dict(schema='nursind.orientation_recovery_pilot.v1',policy=pilot_policy(),region=region,
                                          status='HOLD_READ_FAILED',result=dict(suggested_event=None,error=type(exc).__name__,approval_required=True),
                                          publication='none'))
                    # Add immutable normalized coordinates and expected gap
                    # evidence to underlying local OCR receipt, no state changes.
                    receipt=seal(dict({k:v for k,v in receipt.items() if k!='checksum'},
                                      bbox_normalized=entry['bbox_normalized'],expected_gaps=entry['expected_gaps']))
                    write(path,receipt);counts['new_reads']+=1
            counts[receipt.get('status') or ('suggested_events' if receipt['result']['suggested_event'] else 'unresolved')]+=1
            entries.append(dict(task_id=tid,checksum=receipt['checksum'],path=str(path.relative_to(out))))
        with closing(read_db(workspace)) as db:need(snapshot_revision(db)==plan['workspace_revision'],'analysis_revision_changed_after_checkpoint')
    return seal(dict(schema=SCHEMA,workspace_revision=plan['workspace_revision'],plan_sha256=plan['checksum'],counts=dict(counts),
                     regions=entries,seconds=round(monotonic()-start,3),publication='none'))
