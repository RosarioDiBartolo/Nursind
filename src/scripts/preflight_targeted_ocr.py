"""Targeted OCR F3 preflight: exact sealed review cohort, no rendering or OCR.

Produces conditional adapter selections only; a certified scope is mandatory
for an execution batch. Reservation/execution is a separate guarded operation.
"""
import argparse
from collections import Counter, defaultdict, deque
from contextlib import closing, ExitStack
from hashlib import sha256
import json
import logging
from pathlib import Path
import time

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint, file_digest
from core.punch_coverage.contract import FRAME
from core.tools.review_campaign_exclusion import physical_identity
from core.tools.local_ocr_resources import plan_reservations
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as adapter
from core.workspace import analysis_recovery_queue as historical
from core.workspace import coverage_obligations as cov

LOG=logging.getLogger(__name__)
SCHEMA='nursind.targeted_ocr.f3_preflight.v1'
REVIEW_SCHEMA='nursind.review_candidate_reconciliation.v1'
MAX_PAGES=100
MAX_PRIOR_BYTES=64*1024**2
BATCH_LIMIT=30


def require(condition,reason):
    if not condition:raise ValueError(reason)


def review_status(row):
    rec=row['reconciliation']
    if (rec.get('reviewed_receipts') or rec.get('eligibility')=='REVIEWED'
            or row.get('projected_review_status') not in ('not_reviewed','unreviewed',None)):
        return 'HOLD_PRIOR_REVIEW'
    if (not row.get('projection_ref_matches') or not physical_identity(row)
            or rec.get('hold_reasons') or rec.get('batch_membership')
            or rec.get('eligibility')=='HOLD_UNKNOWN'):
        return 'HOLD_HISTORY_UNKNOWN'
    if rec.get('pending_receipt_scopes'):
        require(rec.get('operationally_eligible') is not True,'pending receipt scope marked eligible')
        return 'HOLD_HISTORY_NOT_CERTIFIED'
    if rec.get('operationally_eligible') is True:
        require(rec.get('eligibility') not in ('POSSIBLY_UNREVIEWED_NOT_CERTIFIED','REVIEWED','HOLD_UNKNOWN',None),
                'inconsistent operational review attestation')
        return 'CERTIFIED_UNREVIEWED'
    return 'HOLD_HISTORY_NOT_CERTIFIED'


def load_cohort(path,expected_sha,revision):
    raw=Path(path).read_bytes()
    require(sha256(raw).hexdigest()==expected_sha,'review_ledger_sha_mismatch')
    data=json.loads(raw)
    require(data['schema']==REVIEW_SCHEMA and str(data['workspace_revision'])==str(revision),
            'review_ledger_schema_or_revision')
    rows=data['records']
    require(len(rows)==data['candidate_universe'] and len({(r['lot'],r['page_ref']) for r in rows})==len(rows),
            'review_ledger_scope_mismatch')
    statuses=[review_status(r) for r in rows]
    require(sum(s=='CERTIFIED_UNREVIEWED' for s in statuses)==data['operational_eligible'],
            'review_ledger_certified_count_mismatch')
    # A protected physical alias blocks every assignment in the cohort.
    aliases=defaultdict(set)
    for row,status in zip(rows,statuses):
        aliases[physical_identity(row)].add(status)
    results=[]
    for row,status in zip(rows,statuses):
        if aliases[physical_identity(row)] - {'CERTIFIED_UNREVIEWED'}:
            if status=='CERTIFIED_UNREVIEWED':status='HOLD_PHYSICAL_REVIEW_ALIAS'
        results.append((row,status))
    return data,results



SCOPE_SCHEMA='nursind.review_history_scoped_pilot_attestation.v1'
SCOPE_GATE='SCOPED_NONINTERSECTION_LOCAL_PROPOSAL_ONLY'
SCOPED_ADMISSION='USER_AUTHORIZED_LOCAL_PROPOSAL_ONLY_SUBJECT_TO_FRESH_PREFLIGHT_AND_ROI_GUARD'


def load_scoped(path,sha,revision,source_path):
    raw=Path(path).read_bytes();require(sha256(raw).hexdigest()==sha,'scoped_attestation_sha_mismatch')
    scope=json.loads(raw)
    require(scope['schema']==SCOPE_SCHEMA and str(scope['workspace_revision'])==str(revision)
        and scope['proposal_only'] is True and scope['operational_eligible']==0
        and scope['global_release']=='BLOCKED','scope_not_proposal_only')
    base,base_rows=load_cohort(source_path,scope['source_ledger_sha256'],revision)
    original={(r['lot'],r['page_ref']):(r,status) for r,status in base_rows}
    protected={physical_identity(r) for r,status in base_rows if status in ('HOLD_PRIOR_REVIEW','HOLD_HISTORY_UNKNOWN','HOLD_PHYSICAL_REVIEW_ALIAS')}
    results=[];seen=set()
    for r in scope['records']:
        key=(r['lot'],r['page_ref']); evidence=r['evidence']
        require(key in original and key not in seen and r['lot'].startswith('Blocco 1/'),
                'invalid scoped assignment')
        seen.add(key);old,status=original[key]
        require(physical_identity(old)==physical_identity(r) and physical_identity(r) not in protected and old['gap_signals']==r['gap_signals']
            and status=='HOLD_HISTORY_NOT_CERTIFIED' and not old['reconciliation']['pending_receipt_scopes']
            and not old['reconciliation']['reviewed_receipts'] and not old['reconciliation']['hold_reasons']
            and not old['reconciliation']['batch_membership'],'scoped candidate no longer matches source ledger')
        require(r['status']=='SCOPED_INVENTORY_NONINTERSECTION_ONLY'
            and r['admission']==SCOPED_ADMISSION and evidence['v2_ledger_sha256']==scope['source_ledger_sha256']
            and evidence['projection_ref_matches'] is True
            and all(evidence[k]==[] for k in ('exact_receipt_matches','dispatch_membership','hold_reasons','pending_scopes'))
            and all(evidence[k] is False for k in ('unresolved_same_lot','unresolved_current_source_digest_any_page',
                'unresolved_document_identifier_any_page','pending_legacy_or_cache_same_lot')),
            'scoped nonintersection attestation invalid')
        results.append((old,SCOPE_GATE))
    require(len(results)==scope['candidate_count'] and len({physical_identity(r) for r,_ in results})==len(results),
            'scoped count or physical alias mismatch')
    return scope,results


def frame_screen(runs,revision,rows,skip_report=None,visual_path=None):
    workspace=runs/'.workspace.sqlite'; skipped=set(); skipped_rows=[]
    if skip_report:
        old=json.loads(Path(skip_report).read_bytes()); ident=old.pop('id')
        require(old['schema']==SCHEMA and old['revision']==revision and fingerprint(old)==ident,'skip report seal')
        skipped={(r['lot'],r['ref']) for r in old['pages']}
        skipped_rows=old['pages']
    statuses=[];eligible=[]
    with closing(analysis.read_db(workspace)) as db:
        require(analysis.Workspace._revision(db)==revision,'workspace_revision_changed')
        for idx,(r,gate) in enumerate(rows,1):
            key=r['lot'],r['page_ref']
            q=db.execute("""select number,
                json_extract(payload,'$.page_record.source_digest') as source,
                json_extract(payload,'$.geometry.layout_revision') as layout,
                json_extract(payload,'$.geometry.rotation_ccw') as rotation,
                json_extract(payload,'$.integration_context.spatial_context.rotation_ccw') as layout_rotation,
                json_extract(payload,'$.integration_context.spatial_context.ocr_deskew_degrees') as deskew
                from pages where lot=? and ref=?""",key).fetchone()
            status='HOLD_EXPLICIT_FRAME_MISSING'
            if not q or (q['source'],q['number'])!=physical_identity(r):status='HOLD_SOURCE_IDENTITY_MISMATCH'
            elif key in skipped:status='SKIP_PREVIOUS_DIAGNOSTIC'
            elif q['rotation'] in (0,90,180,270) and q['rotation']==q['layout_rotation'] and q['deskew'] in (None,0,False):
                status='EXPLICIT_FRAME_METADATA_CANDIDATE';eligible.append((r,gate))
            statuses.append(dict(lot=key[0],ref=key[1],status=status,
                 source_digest=r['source_digest'],page_no=r['original_page'],
                 rotation=q['rotation'] if q else None,layout_rotation=q['layout_rotation'] if q else None,
                 layout_revision=q['layout'] if q else None,deskew=q['deskew'] if q else None))
            if idx%25==0:LOG.info('Scoped frame metadata %d/%d checked',idx,len(rows))
        require(analysis.Workspace._revision(db)==revision,'workspace_revision_changed')
    visual=[]
    if visual_path:
        with closing(cov.ro(visual_path)) as db:
            seal=json.loads(db.execute("select value from meta where key='seal'").fetchone()[0]);require(seal['revision']==revision,'visual_revision_mismatch')
            for r in skipped_rows:
                q=db.execute('select status,detail_sha,payload from pages where lot=? and ref=?',(r['lot'],r['ref'])).fetchone()
                if q:
                    v=cov.unpack(q['payload']);i=v.get('identity',{})
                    same=(i.get('source_digest'),i.get('page_no'))==(r['source_digest'],r['page_no'])
                    visual.append(dict(lot=r['lot'],ref=r['ref'],status=q['status'],source_page_matches=same,
                         frame_bound=v.get('frame_bound') is True,provisional_alignment=v.get('provisional_alignment'),
                         coordinate_frame=v.get('coordinate_frame'),layout_revision=i.get('layout_revision'),
                         detail_sha=q['detail_sha']))
                else:visual.append(dict(lot=r['lot'],ref=r['ref'],status='RECEIPT_NOT_AVAILABLE'))
    return eligible,{'counts':dict(Counter(s['status'] for s in statuses)),'records':statuses,
         'previous_visual_receipts':visual,'scope':'metadata prefilter only; exact trace/frame guard still required'}


def ordered_candidates(rows,certified_only=False):
    groups=defaultdict(deque)
    for row,status in sorted(rows,key=lambda x:(-x[0]['gap_signals'],x[0]['lot'],x[0]['page_ref'])):
        if status in ('CERTIFIED_UNREVIEWED',SCOPE_GATE) or (not certified_only and status=='HOLD_HISTORY_NOT_CERTIFIED'):
            groups[row['lot'].split('/')[0]].append((row,status))
    order=[]
    while groups:
        for block in sorted(list(groups)):
            order.append(groups[block].popleft())
            if not groups[block]:del groups[block]
    return order


def prior_inventory(runs,targets,max_bytes):
    """Reuse existing historical receipt readers; no active producer SQLite scan."""
    paths=sorted({p.resolve() for p in historical.receipt_files(runs)})
    stats=[(p,p.stat()) for p in paths]
    total_bytes=sum(s.st_size for _,s in stats)
    if total_bytes>max_bytes:
        return defaultdict(list),{'complete':False,'files':len(paths),'bytes':total_bytes,
            'scanned_files':0,'reason':'HOLD_PRIOR_INVENTORY_BUDGET'}
    target_bytes=[k.encode() for k in sorted(targets)]
    index=defaultdict(list);lineage=[]
    for idx,(path,before) in enumerate(stats,1):
        raw=path.read_bytes()
        after=path.stat()
        require((before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns),
                'HOLD_HISTORY_RECEIPT_CHANGED')
        lineage.append([str(path),sha256(raw).hexdigest()])
        if any(s in raw for s in target_bytes):
            for r in historical.records(path,json.loads(raw)):
                if r['source'] in targets:index[r['source'],r['page']].append(r)
        if idx%200==0:LOG.info('Prior OCR receipts %d/%d checked',idx,len(paths))
    return index,{'complete':True,'files':len(paths),'bytes':total_bytes,
                  'inventory_sha':fingerprint(lineage),'matched_regions':sum(map(len,index.values()))}



def verified_obligation_seal(db,revision):
    seal=json.loads(db.execute("select value from meta where key='seal'").fetchone()[0])
    summary=json.loads(db.execute("select value from meta where key='summary'").fetchone()[0])
    require(seal['schema']==cov.SCHEMA and seal['producer']==cov.policy_digest() and
            seal['revision']==revision and summary['processed']==summary['expected_pages']
            and not seal.get('selection'),'completed_obligation_scope_or_seal_mismatch')
    return seal


def prior_from_obligation_index(runs,obligations,seal,targets):
    # Reuse the producer-indexed historical digest; no raw receipt rescan.
    path=obligations.with_suffix('.receipts.sqlite')
    if not path.is_file():
        return defaultdict(list),{'complete':False,'files':0,'bytes':0,'reason':'HOLD_COMPLETED_PRIOR_INDEX_MISSING'}
    with closing(cov.ro(path)) as db:
        md=dict(db.execute('select key,value from metadata'))
        require(md=={'schema':historical.SCHEMA,'policy':historical.policy()},
                'HOLD_PRIOR_INDEX_POLICY_MISMATCH')
        digest=fingerprint([tuple(r) for r in db.execute(
            'select source,page,layout,words,bbox,receipt,status from regions order by source,page,path,ordinal')])
        require(digest==seal['historical_digest'],'HOLD_PRIOR_INDEX_SEAL_MISMATCH')
        actual={str(p.resolve()):p for p in historical.receipt_files(runs)}
        indexed={r['path']:r for r in db.execute('select * from files')}
        require(actual.keys()==indexed.keys(),'HOLD_PRIOR_INDEX_FILE_INVENTORY_CHANGED')
        for idx,(name,p) in enumerate(actual.items(),1):
            stat=p.stat(); r=indexed[name]
            require((stat.st_size,stat.st_mtime_ns)==(r['size'],r['mtime']),
                    'HOLD_PRIOR_INDEX_FILE_STAT_CHANGED')
            if idx%2000==0:LOG.info('Prior index stat validation %d/%d',idx,len(actual))
        index=defaultdict(list);verified_paths=set()
        for source in sorted(targets):
            for r in db.execute('select * from regions where source=?',(source,)):
                if r['path'] not in verified_paths:
                    require(file_digest(actual[r['path']])==indexed[r['path']]['sha'],
                            'HOLD_MATCHING_PRIOR_RECEIPT_SHA_CHANGED')
                    verified_paths.add(r['path'])
                index[source,r['page']].append(dict(source=source,page=r['page'],layout=r['layout'],
                    words=json.loads(r['words']),bbox=json.loads(r['bbox']),receipt=r['receipt']))
    return index,{'complete':True,'files':len(actual),'bytes':sum(r['size'] for r in indexed.values()),
                  'historical_digest':digest,'matching_receipt_sha_verified':len(verified_paths),
                  'matched_regions':sum(map(len,index.values())),'index':str(path)}

def overlap(a,b):
    return min(a[2],b[2])>max(a[0],b[0]) and min(a[3],b[3])>max(a[1],b[1])


def expanded(box):
    p=max((box[3]-box[1])*.15,1)
    return [box[0]-p,box[1]-p,box[2]+p,box[3]+p]


def prior_conflict(task,prior):
    i=task['identity']
    for r in prior:
        # Legacy frames that differ cannot safely localize physical overlaps.
        if r['layout']!=i['layout_revision']:
            return 'HOLD_PRIOR_LAYOUT_UNBOUND'
        if set(r['words'])&set(i['word_indices']) or overlap(expanded(r['bbox']),expanded(i['bbox'])):
            return 'HOLD_PRIOR_OCR_OVERLAP'
    return None


def geometry_guard(i,layout):
    b=i['bbox'];outer=expanded(b)
    if not (0<=outer[0]<outer[2]<=layout['width'] and 0<=outer[1]<outer[3]<=layout['height']):
        return 'HOLD_EDGE'
    if (outer[2]-outer[0])*(outer[3]-outer[1])>10000:
        return 'HOLD_OVERSIZED_CROP'
    if any(layout.get(k) not in (None,0,False) for k in ('deskew','deskew_angle','deskew_degrees','ocr_deskew_degrees')):
        return 'HOLD_DESKEW_FRAME'
    for w in layout['words']:
        if w['word_index'] in i['word_indices']:continue
        wb=[w[k] for k in ('x0','y0','x1','y1')]
        if adapter.intersection(outer,wb)>.1*(wb[2]-wb[0])*(wb[3]-wb[1]):
            return 'HOLD_NEIGHBOR'
    return None


def extract_page(live,trace_db,job,row,revision,prior,obligation_db=None):
    """Pure existing adapter semantics: revalidate exact trace and current page."""
    lot,ref=row['lot'],row['page_ref']
    require(analysis.Workspace._revision(live)==revision,'workspace_revision_changed')
    trace_row=trace_db.execute("select * from pages where job_id=? and lot=? and ref=? "
        "and iteration_count>0 and status in ('HOLD','COMPLETE_ANALYSIS')",(job['job_id'],lot,ref)).fetchone()
    if trace_row is None:return [],Counter({'HOLD_TRACE_NOT_AVAILABLE':1})
    _,page,layout,ident=analysis.exact_page(live,trace_row,{})
    bind=cov.binding(lot,ref,page)
    require((bind['source_digest'],bind['page_no'])==physical_identity(row),'candidate_page_identity_changed')
    if bind['frame']!=FRAME:return [],Counter({'HOLD_UNBOUND_FRAME':1})
    trace,outcome=adapter.trace_evidence(trace_db,trace_row,job['job_id'],ident,job['policy_sha'])
    counts=Counter();tasks={}
    for request,candidate,search in adapter.atomic_requests(trace,ident):
        strategy=adapter.decide(page,layout,request,candidate,search)
        if strategy not in ('LOCAL_OCR','CHECK_LOCAL_INK'):
            counts[strategy]+=1;continue
        i=adapter.make_identity(lot,ref,page,ident,request,candidate,search)
        gate=geometry_guard(i,layout)
        if gate:counts[gate]+=1;continue
        gate=prior_conflict({'identity':i},prior)
        if gate:counts[gate]+=1;continue
        rid=fingerprint([i['source_digest'],i['page_no'],i['layout_revision'],bind['rotation_ccw'],i['bbox_normalized']])
        task=dict(id=rid,identity=bind,bbox=i['bbox_normalized'],words=i['word_indices'],
                  strategy=strategy,execution_admissible=True,publication='PROPOSAL_ONLY',
                  block=lot.split('/')[0],job_id=job['job_id'],
                  selection=dict(lot=lot,ref=ref,roi_id=i['roi_id'],strategy=strategy,
                    identity=i,output_digest=outcome,request_sha256=fingerprint(request)))
        if obligation_db is not None:
            hit=obligation_db.execute('select lot,ref,payload from queue where id=?',(rid,)).fetchone()
            if hit is None:counts['HOLD_NOT_IN_COMPLETED_OBLIGATION_QUEUE']+=1;continue
            q=cov.unpack(hit['payload'])
            if (hit['lot'],hit['ref'])!=(lot,ref) or not q['execution_admissible'] or q['strategy']!=strategy:
                counts['HOLD_OBLIGATION_IDENTITY_MISMATCH']+=1;continue
            qi=q['trace']
            if qi['identity']!=i or qi['output_digest']!=outcome or qi['request_sha256']!=fingerprint(request):
                counts['HOLD_OBLIGATION_TRACE_MISMATCH']+=1;continue
        if rid in tasks:counts['HOLD_DUPLICATE_REGION']+=1;continue
        tasks[rid]=task
    selected=[]
    for task in sorted(tasks.values(),key=lambda t:(t['strategy']!='LOCAL_OCR',t['id'])):
        if any(overlap(expanded(task['selection']['identity']['bbox']),
                       expanded(t['selection']['identity']['bbox'])) or set(task['words'])&set(t['words'])
               for t in selected):
            counts['HOLD_WITHIN_PAGE_OVERLAP']+=1;continue
        if len(selected)>=cov.MAX_PER_PAGE:
            counts['HOLD_PAGE_BUDGET']+=1;continue
        selected.append(task);counts[task['strategy']]+=1
    return selected,counts


def assemble_batch(tasks,review_by_page,workers,*,prior_complete):
    if not prior_complete:return [],{'held':[],'reason':'HOLD_PRIOR_INVENTORY_INCOMPLETE','worker_source_groups':[]}
    # Only certified inputs can leave the diagnostic candidate list.
    certified=[t for t in tasks if review_by_page.get(physical_identity(t['identity'])) in ('CERTIFIED_UNREVIEWED',SCOPE_GATE)]
    eligible=[];held=[];ids=set()
    for t in sorted(certified,key=lambda t:(t['strategy']!='LOCAL_OCR',t['id'])):
        if t['id'] in ids:
            held.append(dict(id=t['id'],reason='HOLD_DUPLICATE_PHYSICAL_ID'));continue
        ids.add(t['id'])
        i=t['selection']['identity']
        if any(physical_identity(pr['identity'])==physical_identity(t['identity']) and
               (pr['identity']['layout_revision']!=t['identity']['layout_revision'] or
                overlap(expanded(pr['selection']['identity']['bbox']),expanded(i['bbox'])))
               for pr in eligible):
            held.append(dict(id=t['id'],reason='HOLD_BATCH_PHYSICAL_PAD_OVERLAP'));continue
        if len(eligible)>=BATCH_LIMIT:
            held.append(dict(id=t['id'],reason='HOLD_BATCH_BUDGET'));continue
        eligible.append(t)
    if not eligible:return [],{'held':held,'worker_source_groups':[]}
    reserved=plan_reservations(eligible,prior=[],review_state={k:'UNREVIEWED' for k,v in review_by_page.items()
        if v in ('CERTIFIED_UNREVIEWED',SCOPE_GATE)},workers=workers,producer_verified=True,history_complete=True)
    by_id={t['id']:t for t in eligible}
    reserved['held'].extend(held)
    return [by_id[i] for i in reserved['accepted_ids']],reserved


def run(runs,ledger,ledger_sha,revision,limit,offset,workers,obligations=None,prior_budget=MAX_PRIOR_BYTES,source_ledger=None,skip_report=None,visual=None):
    if source_ledger:
        data,rows=load_scoped(ledger,ledger_sha,revision,source_ledger)
        scoped,frame_report=frame_screen(runs,revision,rows,skip_report,visual)
        order=ordered_candidates(scoped)
    else:
        data,rows=load_cohort(ledger,ledger_sha,revision)
        frame_report=None;order=ordered_candidates(rows)
    chosen=order[offset:offset+limit]
    LOG.info('F3 preflight %d/%d candidate pages (bounded slice offset=%d); zero OCR',len(chosen),len(order),offset)
    targets={r['source_digest'] for r,_ in chosen}
    prior_seal=None
    if not chosen:
        prior=defaultdict(list);history={'complete':False,'files':0,'bytes':0,'reason':'HOLD_NO_EXPLICIT_FRAME_CANDIDATES'}
    elif obligations:
        with closing(cov.ro(obligations)) as db:
            prior_seal=verified_obligation_seal(db,revision)
        prior,history=prior_from_obligation_index(runs,obligations,prior_seal,targets)
    else:
        prior,history=prior_inventory(runs,targets,prior_budget)
    LOG.info('Regional prior inventory files=%d bytes=%d complete=%s',history['files'],history['bytes'],history['complete'])
    workspace=runs/'.workspace.sqlite';results=[];tasks=[];totals=Counter()
    review_by_page={physical_identity(r):s for r,s in chosen}
    # Connections reopen per bounded page, avoiding a long live read transaction.
    with ExitStack() as stack:
        obligation_db=None;obligation_seal=None
        if obligations and chosen:
            obligation_db=stack.enter_context(closing(cov.ro(obligations)))
            seal=verified_obligation_seal(obligation_db,revision)
            require(seal==prior_seal,'obligation_seal_changed')
            obligation_seal=fingerprint(seal)
        start=time.monotonic()
        for idx,(row,review) in enumerate(chosen,1):
            block=row['lot'].split('/')[0];trace_path=analysis.block_dir(runs,block)/'analysis.sqlite'
            available=[];counts=Counter()
            try:
                with analysis.snapshot(workspace) as live,analysis.snapshot(trace_path) as trace_db:
                    jobs=trace_db.execute("select * from jobs where block=? and status in "
                        "('COMPLETE','COMPLETE_WITH_HOLD') order by snapshot_revision desc",(block,)).fetchall()
                    require(len(jobs)==1,'HOLD_ANALYZE_JOB_AMBIGUOUS')
                    available,counts=extract_page(live,trace_db,jobs[0],row,revision,
                                  prior[physical_identity(row)],obligation_db)
            except (ValueError,TypeError,KeyError,IndexError) as exc:
                counts['HOLD_EXACT_TRACE_OR_LAYOUT']+=1
                error=str(exc)[:160]
            else:error=None
            totals.update(counts)
            # Even exact ROI evidence cannot grant review eligibility.
            for t in available:
                t['review_gate']=review
                t['preflight_only']=True
                t['prior_history_verified']=history['complete']
                tasks.append(t)
            results.append(dict(lot=row['lot'],ref=row['page_ref'],source_digest=row['source_digest'],
                page_no=row['original_page'],review_gate=review,counts=dict(counts),
                exact_roi_count=len(available),error=error))
            if idx%5==0 or idx==len(chosen):
                elapsed=time.monotonic()-start
                LOG.info('F3 preflight %d/%d (%.1f%%) elapsed %.1fs ETA %.1fs',
                         idx,len(chosen),100*idx/len(chosen),elapsed,elapsed/idx*(len(chosen)-idx))
    with analysis.snapshot(workspace) as live:
        require(analysis.Workspace._revision(live)==revision,'workspace_revision_changed_after_preflight')
    batch,reservations=assemble_batch(tasks,review_by_page,workers,prior_complete=history['complete'])
    report=dict(schema=SCHEMA,revision=revision,publication='DIAGNOSTIC_ONLY',new_ocr_calls=0,
        ledger_sha256=ledger_sha,scope_source_ledger_sha256=data.get('source_ledger_sha256'),
        frame_screen=frame_report,cohort_counts=dict(Counter(s for _,s in rows)),candidate_pages=len(order),
        page_offset=offset,scanned_pages=len(chosen),prior_inventory=history,obligation_seal=obligation_seal,
        adapter_policy=adapter.policy(),counts=dict(totals),pages=results,
        diagnostic_regions=tasks,guarded_local_proposal_batch=batch,canonical_operational_eligible=0,resource_reservation_proposal=reservations,
        executable_regions=len(batch),status='READY_FOR_GUARDED_RESERVATION' if batch else 'HOLD_NO_CERTIFIED_BATCH',
        execution_contract='Requires latest scoped ledger, global lease before receipt/trace loading, '
            'durable in-flight reservations, exact SHA/source and predecessor revalidation, '
            'single writer; no OCR or reservation performed by this command.')
    report['id']=fingerprint(report)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,default=Path('runs'))
    p.add_argument('--ledger',type=Path,required=True)
    p.add_argument('--ledger-sha',required=True)
    p.add_argument('--revision',type=int,required=True)
    p.add_argument('--limit',type=int,default=30)
    p.add_argument('--offset',type=int,default=0)
    p.add_argument('--workers',type=int,choices=(1,2,4),default=1,help='Advisory source grouping only')
    p.add_argument('--obligations',type=Path)
    p.add_argument('--source-ledger',type=Path,help='Exact v2 source ledger for scoped pilot attestation')
    p.add_argument('--skip-report',type=Path,help='Prior sealed diagnostic preflight; skip these assignments')
    p.add_argument('--visual',type=Path,help='Exact per-page prior visual receipt checks; no scan')
    p.add_argument('--prior-budget-mib',type=int,default=64,help='Bounded historical receipt bytes; larger inventory stays HOLD')
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args()
    if not 1<=a.limit<=MAX_PAGES or a.offset<0 or not 1<=a.prior_budget_mib<=1024:p.error('bounded page scope required')
    if not a.out.resolve().is_relative_to((a.runs/'diagnostics').resolve()):
        p.error('diagnostic report output required')
    setup_logging(verbose=a.verbose);start=time.monotonic()
    report=run(a.runs,a.ledger,a.ledger_sha,a.revision,a.limit,a.offset,a.workers,a.obligations,a.prior_budget_mib*1024**2,a.source_ledger,a.skip_report,a.visual)
    raw=json.dumps(report,ensure_ascii=False,indent=2).encode()
    a.out.parent.mkdir(parents=True,exist_ok=True)
    if a.out.exists():require(a.out.read_bytes()==raw,'existing report differs; new output required')
    else:
        with a.out.open('xb') as f:f.write(raw)
    LOG.info('F3 preflight COMPLETE | %d pages | %d exact diagnostic regions | %d eligible for guarded reservation | %.1fs',
             report['scanned_pages'],len(report['diagnostic_regions']),report['executable_regions'],time.monotonic()-start)
    print(raw.decode() if a.json else f"F3 preflight: {report['scanned_pages']} pages, "
          f"{len(report['diagnostic_regions'])} diagnostic ROI, {report['executable_regions']} "
          f"guarded local proposal ROI, {report['status']}; {a.out}")
    return 0


if __name__=='__main__':raise SystemExit(main())
