"""Exact bounded follow-up of independently coordinate-bound strong ROI candidates."""
from collections import Counter
import json
from pathlib import Path
from time import monotonic

from core.documents.ocr_recovery_reader import CellReader
from core.pipeline.fingerprints import fingerprint,file_digest
from core.pipeline.task_store import run_lease
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as recovery
from core.workspace.analysis_recovery import iter_recovery_receipts,collision
from core.workspace.geometry_recovery import need,seal,verify,write

SCHEMA='nursind.analysis.orientation_followup.v1'
MAX_FRESH=100


def policy():
    return fingerprint([SCHEMA,Path(__file__).read_text(encoding='utf-8-sig'),recovery.policy()])


def exact_atomic(trace,identity,target):
    matches=[]
    for request,candidate,search in recovery.atomic_requests(trace,identity):
        if candidate and candidate['candidate_id']==target['candidate']['candidate_id']:
            need(candidate==target['candidate'],'followup_candidate_changed')
            matches.append((request,candidate,search))
    unique={fingerprint(r[0]):r for r in matches}
    if len(unique)!=1:return None
    return next(iter(unique.values()))


def build(workspace,runs_root,block,analysis_db,job_id,report_path,report_sha,*,max_fresh=MAX_FRESH):
    need(type(max_fresh) is int and 1<=max_fresh<=MAX_FRESH and file_digest(report_path)==report_sha,'followup_scope_or_report_seal')
    report=verify(json.loads(Path(report_path).read_bytes()))
    need(report['schema']=='nursind.targeted_queue.orientation_feasibility.v1' and report['block']==block,'followup_report_scope')
    records=[(r['proof'],t) for r in report['records'] if r['status']=='ORIENTATION_BOUND_ZERO' for t in r['targets']]
    need(len(records)==report['counts'].get('ORIENTATION_BOUND_ZERO',0) and len({t['roi_id'] for _,t in records})==len(records),'followup_report_target_count')
    start=monotonic();holds=[];planned=[]
    with analysis.snapshot(workspace) as live:
        revision=analysis.Workspace._revision(live)
    previous=[r for b in analysis.BLOCKS for adapter in (iter_recovery_receipts,recovery.iter_request_recovery_receipts)
              for r in adapter(block=b,runs_root=runs_root,revision=revision)]
    targets={(t['source_digest'],int(t['ref'].rsplit('#p',1)[-1])) for _,t in records}
    history=recovery.previous_history(runs_root,targets)
    for proof,target in records:
        lot,ref=target['lot'],target['ref']
        def hold(status):holds.append(dict(lot=lot,ref=ref,roi_id=target['roi_id'],status=status))
        with analysis.snapshot(workspace) as live,analysis.snapshot(analysis_db) as trace_db:
            need(analysis.Workspace._revision(live)==revision,'followup_revision_changed')
            job=trace_db.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,block)).fetchone()
            need(job is not None,'followup_job_missing')
            row=trace_db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(job_id,lot,ref)).fetchone()
            if row is None:hold('HOLD_TRACE_MISSING');continue
            try:_,page,layout,identity=analysis.exact_page(live,row,{})
            except (ValueError,TypeError,KeyError):hold('HOLD_CHANGED_PREDECESSOR');continue
            if any(identity[k]!=target[k] for k in ('source_digest','layout_revision','page_sha','predecessor')):
                hold('HOLD_CHANGED_PREDECESSOR');continue
            trace,outcome=recovery.trace_evidence(trace_db,row,job_id,identity,job['policy_sha'])
            atom=exact_atomic(trace,identity,target)
            if atom is None:hold('HOLD_NO_UNIQUE_CANONICAL_REQUEST');continue
            request,candidate,search=atom
            if recovery.decide(page,layout,request,candidate,search)!='LOCAL_OCR':
                hold('HOLD_CURRENT_REQUEST_POLICY');continue
            i=recovery.make_identity(lot,ref,page,identity,request,candidate,search)
            need(i['roi_id']==target['roi_id'],'followup_region_changed')
            gaps=[dict(gap_id=g['gap_id'],gap_sha256=g.get('gap_fingerprint')) for g in trace['gaps']
                  if g['gap_id'] in request['gap_ids'] and recovery.box(g.get('bbox')) and recovery.intersection(i['bbox_normalized'],g['bbox'])>0]
            i['gap_ids']=[g['gap_id'] for g in gaps]
            task=dict(identity=i,trace=dict(job_id=job_id,iteration=1,output_digest=outcome,request_sha256=fingerprint(request)),
                      expected_gaps=gaps,strategy='LOCAL_OCR',direction=target['direction'],printed_date=target['date'])
            key=recovery.region_key(i)
            overlapping=[r for r in previous if collision(key,r)]
            if overlapping:hold('HOLD_PREVIOUS_PHYSICAL_RECEIPT');continue
            if any(set(i['word_indices'])&set(r['region']['word_indices']) or recovery.intersection(i['bbox'],r['region']['bbox'])>0
                   for r in history.get((i['source_digest'],i['page_no']),[])):
                hold('HOLD_PREVIOUS_HISTORICAL_TOKEN');continue
            if any(collision(key,recovery.region_key(t['task']['identity'])) for t in planned):
                hold('HOLD_OVERLAPPING_NEW_ROI');continue
            if len(planned)>=max_fresh:hold('DEFER_BUDGET');continue
            try:status,_,_,fresh_proof=recovery.attempt(workspace,live,page,task,None,False)
            except (ValueError,TypeError,KeyError,OSError,RuntimeError) as exc:
                hold('HOLD_EXACT_PREFLIGHT_'+type(exc).__name__);continue
            if fresh_proof!=proof:hold('HOLD_COORDINATE_PROOF_CHANGED');continue
            if status!='QUEUED_LOCAL_OCR':hold(status);continue
            planned.append(dict(task=task,orientation_proof=proof,source_report_target_sha256=fingerprint(target)))
    with analysis.snapshot(workspace) as live:need(analysis.Workspace._revision(live)==revision,'followup_revision_changed')
    counts=Counter(r['status'] for r in holds);counts['queued']=len(planned)
    need(len(planned)+len(holds)==len(records),'followup_scope_count')
    return seal(dict(schema=SCHEMA,policy=policy(),workspace_revision=revision,block=block,job_id=job_id,report_sha256=report_sha,
                     counts=dict(counts),planned=planned,holds=holds,seconds=round(monotonic()-start,3),publication='none'))


def execute(workspace,runs_root,analysis_db,plan,*,reader=None):
    verify(plan)
    need(plan['schema']==SCHEMA and plan['policy']==policy() and len(plan['planned'])<=MAX_FRESH,'followup_plan_invalid')
    from core.workspace.orientation_binding import prove
    reader=reader or CellReader()
    root=recovery.output_root(runs_root,plan['block']);counts=Counter();results=[];start=monotonic()
    with run_lease(root/'request-recovery.lock'):
        observed=[r for b in analysis.BLOCKS for adapter in (iter_recovery_receipts,recovery.iter_request_recovery_receipts)
                  for r in adapter(block=b,runs_root=runs_root,revision=plan['workspace_revision'])]
        for entry in plan['planned']:
            task=entry['task'];i=task['identity']
            path=root/'regions'/(fingerprint([i['lot'],i['ref'],i['roi_id']])+'.json')
            with analysis.snapshot(workspace) as live,analysis.snapshot(analysis_db) as trace_db:
                need(analysis.Workspace._revision(live)==plan['workspace_revision'],'followup_revision_changed')
                row=trace_db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(plan['job_id'],i['lot'],i['ref'])).fetchone()
                _,page,_,identity=analysis.exact_page(live,row,{})
                need(all(identity[k]==i[k] for k in ('source_digest','layout_revision','page_sha','predecessor')),'followup_predecessor_changed')
                if path.exists():
                    old=verify(json.loads(path.read_bytes()))
                    need(old['identity']==i and old['trace']==task['trace'],'followup_checkpoint_conflict')
                    counts['reused_checkpoint']+=1;results.append(old['checksum']);continue
                if any(collision(recovery.region_key(i),r) for r in observed):
                    counts['HOLD_PREVIOUS_PHYSICAL_RECEIPT_AT_EXECUTION']+=1;continue
                need(prove(workspace,live,i['lot'],page)==entry['orientation_proof'],'followup_proof_changed_before_read')
                try:
                    status,readings,evidence,orientation=recovery.attempt(workspace,live,page,task,reader,True)
                except (ValueError,KeyError,OSError,RuntimeError) as exc:
                    if getattr(reader,'engine_error',None):raise
                    status,readings,evidence,orientation='HOLD_EXACT_READ',[],dict(approval_required=True,error=type(exc).__name__),entry['orientation_proof']
                need(orientation==entry['orientation_proof'],'followup_proof_changed_during_read')
            receipt=seal(dict(schema=recovery.SCHEMA,policy=recovery.policy(),identity=i,trace=task['trace'],expected_gaps=task['expected_gaps'],
                              strategy=task['strategy'],status=status,readings=readings,evidence=evidence,orientation=orientation,
                              followup=dict(plan_sha256=plan['checksum'],report_sha256=plan['report_sha256']),publication='none'))
            write(path,receipt);observed.append(recovery.receipt_view(receipt,path))
            counts[status]+=1
            if readings:counts['new_reads']+=1
            if evidence.get('suggested_event'):counts['suggested_events']+=1
            results.append(receipt['checksum'])
        with analysis.snapshot(workspace) as live:need(analysis.Workspace._revision(live)==plan['workspace_revision'],'followup_revision_changed_after_checkpoint')
    return seal(dict(schema=SCHEMA,plan_sha256=plan['checksum'],workspace_revision=plan['workspace_revision'],block=plan['block'],
                     counts=dict(counts),receipt_ids=results,seconds=round(monotonic()-start,3),publication='none'))
