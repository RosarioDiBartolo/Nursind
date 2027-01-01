"""Proof-aware, bounded F3 proposal-only regional OCR for omitted historical zero.

Default is a dry plan. Explicit execution requires an exact external plan SHA,
under the shared lease; one source group, one writer, no implicit retry.
"""
import argparse
from collections import Counter, defaultdict
from calendar import monthrange
import re
from statistics import median
from contextlib import closing
from hashlib import sha256
import json
import logging
from pathlib import Path
import time

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint,file_digest
from core.pipeline.task_store import run_lease
from core.pipeline.progress import progress_operation
from core.pipeline.completion import track_progress
from core.tools.local_ocr_resources import read_verified_source,reverify_source_before_commit
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as adapter
from core.workspace import orientation_binding as binding
from core.workspace.page_state_storage import archive_history, history_context, source_history
from core.documents.ocr_recovery_reader import CellReader,source_box
from core.documents import ocr_recovery_policy, ocr_recovery_reader
from core.documents.rapid_ocr import MODEL
from core.parsing import infer_year_month_from_text
from core.documents.pdf_sources import PDFSources
from preflight_targeted_ocr import (require,load_scoped,geometry_guard,prior_conflict,physical_identity,
    prior_from_obligation_index,expanded,overlap,SCOPE_GATE)
from index_targeted_ocr_receipts import SCHEMA as INDEX_SCHEMA
from attest_targeted_ocr_frame import SCHEMA as FRAME_SCHEMA

LOG=logging.getLogger(__name__)
SCHEMA='nursind.targeted_ocr.proof_aware_pilot.v1'
READER=MODEL+'-CPU'
CONTROL_SCHEMA='nursind.targeted_ocr.independent_geometry_controls.v1'
MAX_REGIONS=3


def verified_json(path,expected_sha=None):
    raw=Path(path).read_bytes()
    if expected_sha:require(sha256(raw).hexdigest()==expected_sha,'sealed_file_sha_changed')
    data=json.loads(raw);ident=data.get('id');copy=dict(data);copy.pop('id',None)
    require(fingerprint(copy)==ident,'sealed_json_id_changed')
    return data


def seal_controls(frame_report,page_no,source_digest,verdicts,reviewer,*,upright):
    """Human/agent geometry-only verdict, never a punch or date attestation."""
    report=verified_json(frame_report)
    require(report['schema']==FRAME_SCHEMA and report['new_ocr_calls']==0,'frame_report_contract')
    found=[r for r in report['records'] if r['source_digest']==source_digest and r['page_no']==page_no]
    require(len(found)==1,'control_page_identity')
    r=found[0];proof=binding.verify(r['proof'])
    require(r['status']=='HOLD_INDEPENDENT_CONTROL_ATTESTATION_PENDING' and
        proof['rotation_ccw_resolved']==0 and len(r['controls'])==4 and
        len(verdicts)==4 and all(v is True for v in verdicts) and bool(reviewer) and upright is True,
        'four_independent_controls_required')
    require(file_digest(Path(r['contact_sheet']))==r['contact_sha'],'control_artifact_changed')
    receipt=dict(schema=CONTROL_SCHEMA,revision=report['revision'],frame_report_id=report['id'],
        scoped_ledger_sha=report['scope_ledger_sha'],lot=r['lot'],ref=r['ref'],
        source_digest=source_digest,page_no=page_no,layout_revision=r['layout_revision'],
        page_sha=r['page_sha'],orientation_proof_checksum=proof['checksum'],
        contact_sha=r['contact_sha'],control_digest=fingerprint(r['controls']),
        control_word_indices=[x['word_index'] for x in r['controls']],
        control_verdicts=verdicts,reader_text_upright=True,reviewer=reviewer,
        scope='coordinate_binding_only; no attendance annotation',publication='none')
    receipt['id']=fingerprint(receipt)
    return receipt


def read_frame(frame_path,control_path):
    frame=verified_json(frame_path); control=verified_json(control_path)
    require(frame['schema']==FRAME_SCHEMA and control['schema']==CONTROL_SCHEMA
        and control['frame_report_id']==frame['id'] and control['scoped_ledger_sha']==frame['scope_ledger_sha']
        and control['reader_text_upright'] is True and control['control_verdicts']==[True]*4,'frame_control_not_attested')
    matches=[r for r in frame['records'] if (r['lot'],r['ref'],r['source_digest'],r['page_no'])==
             tuple(control[k] for k in ('lot','ref','source_digest','page_no'))]
    require(len(matches)==1,'frame_record_not_unique')
    record=matches[0]
    require(record['status']=='HOLD_INDEPENDENT_CONTROL_ATTESTATION_PENDING' and
        record['layout_revision']==control['layout_revision'] and record['page_sha']==control['page_sha']
        and [x['word_index'] for x in record['controls']]==control['control_word_indices']
        and len(set(control['control_word_indices']))==4
        and fingerprint(record['controls'])==control['control_digest']
        and file_digest(Path(record['contact_sheet']))==record['contact_sha']==control['contact_sha'],
        'frame_control_identity_changed')
    proof=binding.verify(record['proof'])
    require(proof['checksum']==control['orientation_proof_checksum'] and proof['rotation_ccw_resolved']==0
        and proof['identity']['policy']==binding.policy() and proof['status']=='RASTER_EXACT_GEOMETRY_ZERO'
        and all(proof['identity'][k]==record[k] for k in ('lot','ref','source_digest','page_no','layout_revision')),
        'orientation_policy_or_proof_changed')
    return frame,control,record,proof


def check_history(live,record):
    aliases=live.execute("""SELECT p.lot,p.ref,p.doc FROM documents d
        JOIN pages p ON p.lot=d.lot AND p.doc=d.id
        WHERE json_extract(d.payload,'$.source_digest')=? AND p.number=?""",
        (record['source_digest'],record['page_no'])).fetchall()
    require(len(aliases)==1 and tuple(aliases[0][:2])==(record['lot'],record['ref']),
            'physical_alias_missing_or_ambiguous')
    lot,ref,doc=aliases[0]
    history=history_context(source_history(live,lot,doc),archive_history(live,lot,doc),
        dict(ref=ref,source_sha256=record['source_digest'],page=record['page_no']))
    require(not history['history_protected'] and history['history_scope']=='scoped_nonintersection',
            'history_protected_or_unknown')


def current_trace(runs,live,trace_db,record,proof,revision):
    require(analysis.Workspace._revision(live)==revision,'workspace_revision_changed')
    check_history(live,record)
    block=record['lot'].split('/')[0]
    jobs=trace_db.execute("select * from jobs where block=? and status in ('COMPLETE','COMPLETE_WITH_HOLD')",(block,)).fetchall()
    require(len(jobs)==1,'trace_job_ambiguous')
    job=jobs[0]
    row=trace_db.execute('select * from pages where job_id=? and lot=? and ref=? and iteration_count>0',
                         (job['job_id'],record['lot'],record['ref'])).fetchone()
    require(row is not None,'trace_missing')
    _,page,layout,identity=analysis.exact_page(live,row,{})
    require(identity['page_sha']==record['page_sha'] and identity['predecessor']==record['predecessor']
        and identity['layout_revision']==record['layout_revision'] and identity['source_digest']==record['source_digest']
        and int(page['integration_context']['page']['page_no'])==record['page_no']
        and layout.get('rotation_ccw') is None and page['geometry']['rotation_ccw'] is None
        and not layout.get('ocr_deskew_degrees'),'frame_predecessor_changed')
    # Revalidate original extract bytes/checkpoint and geometry; no extra full raster.
    require(binding.exact_extract(runs/'.workspace.sqlite',live,record['lot'],page)==proof['witness'],
            'exact_extract_witness_changed')
    trace,outcome=adapter.trace_evidence(trace_db,row,job['job_id'],identity,job['policy_sha'])
    return page,layout,identity,job,trace,outcome



def clock_context_index(page,layout):
    """Selection evidence only: printed period, repeated day and explicit E/U lanes.

    Never convert these hypotheses into a task date/direction or admitted event.
    Uses exact existing layout; excludes accounting clocks without a positively
    aligned explicit punch marker from distinct daily rows.
    """
    header='\n'.join(str(line.get('text','')) for line in layout['lines'][:8])
    year,month=infer_year_month_from_text(header)
    pr=page['page_record']
    try:period=(int(pr['page_year']),int(pr['page_month']))
    except (ValueError,TypeError,KeyError):period=None
    if not year or not month or period!=(year,month):return {}
    last=monthrange(year,month)[1]
    byline=defaultdict(list)
    for w in layout['words']:
        if w.get('line_id') is not None:byline[w['line_id']].append(w)
    day_re=re.compile(r'0?[1-9]|[12][0-9]|3[01]')
    explicit=[];day_candidates={}
    for line,words in byline.items():
        ordered=sorted(words,key=lambda w:float(w['x0']))
        markers=[(w,ocr_recovery_policy.explicit_clock(w['text'])) for w in ordered]
        markers=[(w,m) for w,m in markers if m and m[3]]
        if not markers:continue
        first=min(float(w['x0']) for w,_ in markers)
        days=[w for w in ordered if day_re.fullmatch(str(w['text']).strip()) and
              int(w['text'])<=last and float(w['x1'])<=first]
        if not days:continue
        day=days[-1];day_candidates[line]=day
        explicit.extend((line,w,m[0]) for w,m in markers)
    if len(day_candidates)<5:return {}
    day_x=median(float(w['x0']) for w in day_candidates.values())
    day_h=median(float(w['y1'])-float(w['y0']) for w in day_candidates.values())
    tol=max(2.0,.6*day_h)
    support={int(w['text']) for w in day_candidates.values() if abs(float(w['x0'])-day_x)<=tol}
    if len(support)<5:return {}
    # Re-bind each row's own printed cell. No sequence or weekday repair.
    rowdays={}
    for line,words in byline.items():
        hits=[w for w in words if day_re.fullmatch(str(w['text']).strip()) and int(w['text'])<=last
              and abs(float(w['x0'])-day_x)<=tol]
        if len(hits)==1:rowdays[line]=hits[0]
    day_occ=Counter(int(w['text']) for w in rowdays.values())
    out={}
    for line,day in rowdays.items():
        if day_occ[int(day['text'])]!=1:continue
        for w in byline[line]:
            if float(w['x0'])<=float(day['x1']):continue
            raw=str(w['text']).strip()
            marker=ocr_recovery_policy.explicit_clock(raw) or ocr_recovery_policy.glyph_clock(raw)
            malformed=bool(re.fullmatch(r'[0-9OIlSBZ]{1,2}[:.,][0-9OIlSBZ]{2}[.)\]|]?|[0-9OIlSBZ]{4,5}',raw,re.I)
                           and sum(x.isdigit() for x in raw)>=2)
            if not (marker or malformed):continue
            lane=defaultdict(list)
            for other,anchor,direction in explicit:
                if other==line or other not in rowdays or day_occ[int(rowdays[other]['text'])]!=1:continue
                if abs(float(anchor['x0'])-float(w['x0']))<=max(3.,.75*day_h):
                    lane[direction].append((other,anchor['word_index']))
            dirs=[k for k,v in lane.items() if len({ln for ln,_ in v})>=3]
            if len(dirs)!=1:continue
            direction=dirs[0]
            if lane.get('U' if direction=='E' else 'E'):continue
            if marker and marker[0]!=direction:continue
            out[w['word_index']]=dict(status='PRINTED_ROW_AND_EXPLICIT_LANE_CANDIDATE',
                printed_period=f'{year:04d}-{month:02d}',printed_day_cell=str(day['text']),
                day_word_index=day['word_index'],line_id=line,expected_direction=direction,
                explicit_target_marker=bool(marker),clock_shape='EXPLICIT' if marker else 'UNPREFIXED_OR_MALFORMED',
                supporting_word_indices=[idx for _,idx in lane[direction]],
                day_lane_distinct_support=len(support),raw_candidate_text=raw,
                inference_limit='selection context only; OCR/independent proof still required')
    return out


def tasks_from_trace(page,layout,identity,job,trace,outcome,prior,*,decisions=None):
    counts=Counter();unique={};context=clock_context_index(page,layout)
    lanes=[s for group in trace['searches'] for s in group if s.get('kind')=='expected_punch_lane']
    for request,candidate,search in adapter.atomic_requests(trace,identity,layout=layout):
        decision=dict(request_sha256=fingerprint(request),reasons=request['reason_codes'])
        if decisions is not None:decisions.append(decision)
        strategy=adapter.decide(page,layout,request,candidate,search)
        if strategy=='CHECK_LOCAL_INK' and any(
                other is not search and (
                    other.get('line_id')==search['line_id'] and other.get('expected_date')!=search['expected_date']
                    or other.get('expected_date')==search['expected_date'] and other.get('lane_id')==search['lane_id']
                    or adapter.box(other.get('search_bbox')) and adapter.intersection(
                        other['search_bbox'],search['search_bbox'])>0)
                for other in lanes):
            strategy='HOLD_AMBIGUOUS_EMPTY_SLOT'
        decision['decision']=strategy
        if strategy not in ('LOCAL_OCR','CHECK_LOCAL_INK'):
            counts[strategy]+=1;continue
        i=adapter.make_identity(job['exact_lot'],page['page_ref'],page,identity,request,candidate,search)
        decision['roi_id']=i['roi_id']
        exact=[r['receipt'] for r in prior if r.get('receipt') and r['layout']==i['layout_revision']
               and r['words']==i['word_indices'] and r['bbox']==i['bbox']]
        if exact:
            decision.update(decision='REUSE_PRIOR_RECEIPT',receipt_ids=sorted(set(exact)))
            counts['REUSE_PRIOR_RECEIPT']+=1
            continue
        reason=geometry_guard(i,layout) or prior_conflict({'identity':i},prior)
        if reason:
            decision['decision']=reason
            counts[reason]+=1
            continue
        gaps=[dict(gap_id=g['gap_id'],gap_sha256=g.get('gap_fingerprint')) for g in trace['gaps']
              if g['gap_id'] in request['gap_ids'] and adapter.box(g.get('bbox')) and
                 adapter.intersection(i['bbox_normalized'],g['bbox'])>0]
        i['gap_ids']=[g['gap_id'] for g in gaps]
        linked={x.get('expected_date') for seq in trace['searches'] for x in seq if candidate
                and x.get('search_id') in request['search_ids'] and x.get('line_id')==candidate.get('line_id')
                and set(i['word_indices'])<=set(x.get('word_indices',[]))
                and x.get('confidence',{}).get('semantic') in ('BOUND_ROW_DATE','BOUND_ROW_DATE_SUPPORTED_LANE')
                and x.get('expected_date')}
        task=dict(identity=i,trace=dict(job_id=job['job_id'],iteration=1,output_digest=outcome,
                request_sha256=fingerprint(request)),strategy=strategy,expected_gaps=gaps,
                direction=(candidate or {}).get('possible_direction'),
                printed_date=(candidate or search or {}).get('expected_date') or (next(iter(linked)) if len(linked)==1 else None))
        rid=i['roi_id']
        if rid in unique:
            decision['decision']='HOLD_DUPLICATE_TRACE_ROI'
            counts['HOLD_DUPLICATE_TRACE_ROI']+=1
            old=unique[rid]
            if (old['strategy'],old['direction'],old['printed_date'])!=(strategy,task['direction'],task['printed_date']):
                old['conflict']=True
            for g in gaps:
                if g not in old['expected_gaps']:old['expected_gaps'].append(g)
            continue
        if adapter.bound_lane(search):
            task['clock_context']=dict(search_id=search['search_id'],row_id=search['row_id'],
                lane_id=search['lane_id'],explicit_target_marker=False,
                inference_limit='bound search only; no event or absence inferred')
        elif len(i['word_indices'])==1:
            task['clock_context']=context.get(i['word_indices'][0])
        else:task['clock_context']=None
        task['decision']=decision
        unique[rid]=task
    ranked=sorted(unique.values(),key=lambda t:(not bool(t.get('clock_context')),t['strategy']!='LOCAL_OCR',
        not bool((t.get('clock_context') or {}).get('explicit_target_marker')),
        not bool(t['printed_date'] and t['direction'] in ('E','U')),
        (t['identity']['bbox'][2]-t['identity']['bbox'][0])*(t['identity']['bbox'][3]-t['identity']['bbox'][1]),
        t['identity']['roi_id']))
    selected=[]
    for task in ranked:
        i=task['identity']
        decision=task.pop('decision')
        reason=None
        if task.get('conflict'):reason='HOLD_CONFLICTING_TRACE_ROI'
        elif not task.get('clock_context'):reason='HOLD_NO_PRINTED_ROW_AND_EXPLICIT_CLOCK_LANE'
        elif any(set(i['word_indices'])&set(t['identity']['word_indices']) or
               overlap(expanded(i['bbox']),expanded(t['identity']['bbox'])) for t in selected):
            reason='HOLD_PADDED_OVERLAP'
        elif len(selected)>=MAX_REGIONS:reason='HOLD_PAGE_BUDGET'
        if reason:
            counts[reason]+=1
            decision['decision']=reason
            continue
        counts[task['strategy']]+=1
        selected.append(task)
    counts['unique_diagnostic_roi']=len(unique);counts['selected_smallest_disjoint']=len(selected)
    return selected,dict(counts),ranked


def prior_for_source(runs,index_seal,index_sha,revision,source):
    if not index_seal:return [],{'complete':False,'reason':'HOLD_PRIOR_INDEX_MISSING'}
    seal=verified_json(index_seal,index_sha)
    require(seal['schema']==INDEX_SCHEMA and seal['revision']==revision and seal['new_ocr_calls']==0,
            'prior_index_scope_mismatch')
    path=Path(seal['index_path'])
    require(path.is_relative_to((runs/'diagnostics').resolve()) and path.name.endswith('.receipts.sqlite'),
            'prior_index_path_invalid')
    pseudo=path.with_name(path.name.removesuffix('.receipts.sqlite')+'.sqlite')
    index,proof=prior_from_obligation_index(runs,pseudo,seal,{source})
    require(proof['complete'],'prior_index_incomplete')
    return index,proof



def reservation_inventory(runs,source,page_no):
    root=runs/'diagnostics'/'targeted-ocr-f3-reservations'
    prior=[];lineage=[]
    for path in sorted(root.glob('*.json')):
        item=verified_json(path)
        require(item['schema']=='nursind.targeted_ocr.inflight.v1'
            and item['status']=='IN_FLIGHT_OR_UNCERTAIN_NO_AUTOMATIC_RETRY',
            'unrecognized global reservation')
        lineage.append([str(path),item['id']])
        for r in item['regions']:
            if (r['source_digest'],r['page_no'])==(source,page_no):
                prior.append(dict(layout=r['layout_revision'],words=r['word_indices'],bbox=r['bbox']))
    return prior,fingerprint(lineage)


def build(args):
    scope,rows=load_scoped(args.scope,args.scope_sha,args.revision,args.source_ledger)
    frame,control,record,proof=read_frame(args.frame_report,args.control_receipt)
    require(frame['scope_ledger_sha']==args.scope_sha and control['revision']==args.revision,
            'scope_frame_revision_mismatch')
    chosen=[r for r,status in rows if (r['lot'],r['page_ref'],physical_identity(r),status)==
        (record['lot'],record['ref'],(record['source_digest'],record['page_no']),SCOPE_GATE)]
    require(len(chosen)==1,'frame_page_not_scoped')
    prior,prior_proof=prior_for_source(args.runs,args.prior_seal,args.prior_seal_sha,args.revision,record['source_digest'])
    prior_rows=prior.get((record['source_digest'],record['page_no']),[]) if args.prior_seal else []
    reserved,reservation_digest=reservation_inventory(args.runs,record['source_digest'],record['page_no'])
    prior_rows=[*prior_rows,*reserved]
    block=record['lot'].split('/')[0]; trace_path=analysis.block_dir(args.runs,block)/'analysis.sqlite'
    with analysis.snapshot(args.runs/'.workspace.sqlite') as live,analysis.snapshot(trace_path) as trace_db:
        page,layout,ident,job,trace,outcome=current_trace(args.runs,live,trace_db,record,proof,args.revision)
        job=dict(job,exact_lot=record['lot'])
        decisions=[]
        selected,counts,ranked=tasks_from_trace(page,layout,ident,job,trace,outcome,prior_rows,decisions=decisions)
    plan=dict(schema=SCHEMA,revision=args.revision,publication='PROPOSAL_ONLY',canonical_operational_eligible=0,
        scope_sha=args.scope_sha,scope_source_ledger_sha=scope['source_ledger_sha256'],frame_report_id=frame['id'],
        control_attestation_id=control['id'],orientation_proof=proof,source=record['source_digest'],
        page_no=record['page_no'],lot=record['lot'],ref=record['ref'],page_sha=record['page_sha'],
        predecessor=record['predecessor'],reservation_inventory_digest=reservation_digest,prior_index_sha=args.prior_seal_sha,prior_proof=prior_proof,
        adapter_policy=adapter.policy(),consumer_sha=file_digest(Path(__file__)),counts=counts,
        reader=READER,reader_sha=file_digest(Path(ocr_recovery_reader.__file__)),
        diagnostic_regions=ranked,conditional_regions=selected,decisions=decisions,
        tasks=selected if prior_proof['complete'] else [],new_ocr_calls=0,
        status='GUARDED_LOCAL_PROPOSAL_PLAN' if prior_proof['complete'] and selected else 'HOLD_NO_EXECUTION')
    plan['id']=fingerprint(plan)
    return plan,record,proof,trace_path


def execute(args,plan,record,proof,trace_path):
    require(plan['status']=='GUARDED_LOCAL_PROPOSAL_PLAN' and 1<=len(plan['tasks'])<=MAX_REGIONS,
            'plan_not_executable')
    require(plan.get('reader') == READER,'reader_model_changed')
    workspace=args.runs/'.workspace.sqlite';root=adapter.output_root(args.runs,record['lot'].split('/')[0])
    paths=[root/'regions'/(fingerprint([t['identity']['lot'],t['identity']['ref'],t['identity']['roi_id']])+'.json')
           for t in plan['tasks']]
    require(not any(p.exists() for p in paths),'prior_receipt_exists_no_reread')
    # Durable reservation before loading source or model. Existing reservation
    # (including a crashed run) never implies safe retry.
    folder=args.runs/'diagnostics'/'targeted-ocr-f3-reservations';folder.mkdir(parents=True,exist_ok=True)
    reservation=folder/(plan['id']+'.json')
    durable=dict(schema='nursind.targeted_ocr.inflight.v1',plan_id=plan['id'],
                 regions=[{k:t['identity'][k] for k in ('source_digest','page_no','layout_revision','word_indices','bbox','roi_id')}
                          for t in plan['tasks']],status='IN_FLIGHT_OR_UNCERTAIN_NO_AUTOMATIC_RETRY')
    durable['id']=fingerprint(durable)
    with reservation.open('x',encoding='utf-8') as f:
        json.dump(durable,f);f.flush()
        import os;os.fsync(f.fileno())
    source_path=PDFSources(workspace.resolve().parent/'sources').path(plan['source'])
    raw=read_verified_source(source_path,plan['source'])
    import pymupdf
    results=[];reader=CellReader()
    with analysis.snapshot(workspace) as live,analysis.snapshot(trace_path) as trace_db:
        _,layout,*_=current_trace(args.runs,live,trace_db,record,proof,args.revision)
    # Ephemeral, exact proof-bound zero; never update Workspace layout/rotation.
    local_layout={**layout,'rotation_ccw':0}
    with pymupdf.open(stream=raw,filetype='pdf') as pdf:
        page=pdf[plan['page_no']-1]
        for idx,task in enumerate(track_progress(plan['tasks'],stage='F3 regional OCR',total=len(plan['tasks'])),1):
            LOG.info('F3 proposal OCR ROI %d/%d',idx,len(plan['tasks']))
            i=task['identity'];require(not geometry_guard(i,local_layout),'geometry_guard_changed')
            clip,angle=source_box(local_layout,page,i['bbox']);require(angle==0,'frame_transform_not_zero')
            ink=None
            if task['strategy']=='CHECK_LOCAL_INK':
                ink=adapter.crop_check(page,local_layout,i['bbox'])
            if ink and not ink['glyph_like_ink']:
                readings=[];status='NO_GLYPH_LIKE_INK_UNVERIFIED'
                evidence=dict(ink_receipt=ink,approval_required=True,suggested_event=None)
            else:
                readings=reader(page,local_layout,i['bbox'])
                require(len(readings)==2 and {r['variant'] for r in readings}=={'raw','contrast'},'incomplete_reader_variants')
                status='PROPOSAL_REQUIRES_VISUAL_REVIEW'
                evidence=adapter.literal_proposal(dict(direction=task.get('direction'),printed_date=task.get('printed_date')),readings)
                evidence['ink_receipt']=ink
            receipt=adapter.seal(dict(schema=adapter.SCHEMA,policy=adapter.policy(),identity=i,trace=task['trace'],
                    expected_gaps=task['expected_gaps'],strategy=task['strategy'],status=status,
                    readings=readings,evidence=evidence,orientation=proof,publication='none',
                    consumer=dict(schema=SCHEMA,plan_id=plan['id'],control_attestation_id=plan['control_attestation_id'],
                                  reader=READER,reader_sha=file_digest(Path(ocr_recovery_reader.__file__)),
                                  independent_validation=False,
                                  prior_index_sha=plan['prior_index_sha'],source_clip=list(clip),clock_context=task.get('clock_context'))))
            results.append(receipt)
    reverify_source_before_commit(source_path,plan['source'])
    with analysis.snapshot(workspace) as live,analysis.snapshot(trace_path) as trace_db:
        current_trace(args.runs,live,trace_db,record,proof,args.revision)
    # One writer; receipts use existing proposal namespace and schema.
    for path,receipt in zip(paths,results):
        require(not path.exists(),'unexpected_receipt_collision_no_overwrite')
        adapter.write(path,receipt)
    return dict(schema=SCHEMA,plan_id=plan['id'],publication='none',status='COMPLETE',
        new_ocr_regions=sum(bool(r['readings']) for r in results),new_ocr_calls=sum(len(r['readings']) for r in results),
        receipts=[{'path':str(p),'checksum':r['checksum']} for p,r in zip(paths,results)],
        canonical_changes=0,reservation=str(reservation))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,default=Path('runs'));p.add_argument('--revision',type=int,required=True)
    for name in ('scope','source-ledger','frame-report','control-receipt','out'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--scope-sha',required=True)
    p.add_argument('--prior-seal',type=Path);p.add_argument('--prior-seal-sha')
    p.add_argument('--execute-plan',type=Path);p.add_argument('--plan-sha')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose);start=time.monotonic()
    require(bool(a.prior_seal)==bool(a.prior_seal_sha),'prior seal SHA required')
    require(bool(a.execute_plan)==bool(a.plan_sha),'explicit execution plan SHA required')
    root=(a.runs/'diagnostics').resolve()
    require(a.out.resolve().is_relative_to(root) and not a.out.exists(),'fresh diagnostic output required')
    a.out.parent.mkdir(parents=True,exist_ok=True)
    LOG.info('F3 proof-aware %s; max %d ROI, no canonical mutations','execution' if a.execute_plan else 'dry plan',MAX_REGIONS)
    with progress_operation(f'F3 revision {a.revision} | lease and preflight') as progress, run_lease(root/'targeted-ocr-f3.lock'):
        progress.set_activity('verifying scope, frame, history and trace')
        plan,record,proof,trace_path=build(a)
        if a.execute_plan:
            progress.set_activity('checking sealed plan and reading reserved regions')
            expected=verified_json(a.execute_plan,a.plan_sha)
            require(expected==plan,'immutable plan changed')
            result=execute(a,plan,record,proof,trace_path)
            result['id']=fingerprint(result)
        else:result=plan
        progress.set_activity('publishing diagnostic receipt')
        with a.out.open('x',encoding='utf-8') as f:json.dump(result,f,ensure_ascii=False,indent=2)
        progress.finish(details=f"status={result['status']} selected={len(plan['tasks'])} calls={result['new_ocr_calls']} output={a.out}")
    LOG.info('F3 %s COMPLETE %.1fs | %s',result['status'],time.monotonic()-start,a.out)
    print(json.dumps(result,ensure_ascii=False) if a.json else f"F3 {result['status']} | ROI {len(plan['tasks'])} | OCR {result['new_ocr_calls']} | {a.out}")


if __name__=='__main__':main()
