"""General bounded Analyze Documents request adapter: evidence, not publication."""
from collections import Counter, defaultdict
from contextlib import nullcontext
from datetime import date
import hashlib
import json
from pathlib import Path
from time import monotonic

import numpy as np
import pymupdf
from PIL import Image

from core.documents import ocr_recovery_policy
from core.documents.ocr_recovery_reader import CellReader, source_box
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.task_store import run_lease
from core.tools.ocr_region_diagnostics import _glyphs
from core.tools.expected_punch_region import lane_is_terminal_safe
from core.workspace import analyze_documents as analysis
from core.workspace.analysis_recovery import iter_recovery_receipts, collision
from core.workspace.geometry_recovery import need, seal, verify, write, page_eligibility
from core.workspace.expected_punch_gaps import QUALIFIER
from core.workspace.orientation_binding import prove, verified_render_layout, literal_proposal
from core.workspace.recovery_plan import box

SCHEMA='nursind.analysis_request_recovery.v1'
MAX_NEW=100
ROOT='analysis-request-recovery'


def output_root(runs_root,block):
    return Path(runs_root)/'diagnostics'/ROOT/analysis.BLOCKS[block]


def policy():
    return fingerprint([SCHEMA,file_digest(Path(__file__)),file_digest(Path(ocr_recovery_policy.__file__))])


def trace_evidence(db,row,job,identity,policy_sha):
    it=db.execute('SELECT * FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job,row['lot'],row['ref'])).fetchone()
    need(it is not None,'request_trace_missing')
    need(it['input_digest']==fingerprint(dict(identity=identity,policy_sha=policy_sha,iteration=1,previous_output_digest=None,receipt_ids=[])),'request_iteration_input_changed')
    result=defaultdict(list);ids=[]
    for r in db.execute('SELECT evidence_id,kind,payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job,row['lot'],row['ref'])):
        payload=analysis.unpack_payload(r['payload_json'])
        need(fingerprint([r['kind'],payload])==r['evidence_id'],'request_evidence_tampered')
        ids.append(r['evidence_id']);result[r['kind']].append(payload)
    need(fingerprint(dict(summary=json.loads(it['summary_json']),evidence_ids=sorted(ids)))==it['output_digest'],'request_iteration_tampered')
    return result,it['output_digest']


def norm_bbox(w,layout):
    return [w['x0']/layout['width'],w['y0']/layout['height'],w['x1']/layout['width'],w['y1']/layout['height']]


def intersection(a,b):
    return max(0,min(a[2],b[2])-max(a[0],b[0]))*max(0,min(a[3],b[3])-max(a[1],b[1]))


def bound_lane(search):
    if not search or search.get('kind')!='expected_punch_lane' or not all(
            search.get(k) for k in ('row_id','line_id','lane_id','expected_date')):
        return False
    try:
        day=date.fromisoformat(search['expected_date'])
    except (ValueError,TypeError):
        return False
    return (day.isoformat()==search['expected_date'] and not search.get('event_ids')
            and search.get('confidence',{}).get('semantic')=='BOUND_ROW_DATE_SUPPORTED_LANE'
            and bool(box(search.get('search_bbox'))))


def _unconsumed(searches,identity,layout,candidates):
    words={w['word_index']:w for w in layout['words']}
    for s in searches.values():
        ids=s.get('word_indices',[])
        if (s.get('kind') != 'expected_punch_lane' or s.get('status') not in ('TOKENS_FOUND_NO_GEOMETRY_CANDIDATE','UNRESOLVED_GEOMETRY_CANDIDATE')
                or len(ids)!=1 or ids[0] not in words):
            continue
        w=words[ids[0]]
        if lane_is_terminal_safe(str(w['text']).strip()) or any(
                link.get('parsed_event_ids') or link.get('effective_event_ids')
                for link in s.get('occurrences', [])):
            continue
        bbox=norm_bbox(w,layout)
        if not box(bbox):
            continue
        cid=fingerprint([identity['layout_revision'],s['search_id'],ids])
        linked=[c for c in candidates.values() if ids[0] in c.get('word_indices',[])]
        conflict=any((c.get('disposition') or {}).get(k) for c in linked
                     for k in ('covered','event_ids','possible_value_ids'))
        conflict |= any((c.get('disposition') or {}).get('priority') in ('LOW','HOLD')
                        or c.get('expected_date') not in (None,s.get('expected_date'))
                        or c.get('lane_id') not in (None,s.get('lane_id')) for c in linked)
        conflict |= len({c['possible_direction'] for c in linked if c.get('possible_direction')})>1
        conflict |= any(other is not s and other.get('kind')=='expected_punch_lane' and
                        (ids[0] in other.get('word_indices',[]) or
                         other.get('line_id')==s.get('line_id') and other.get('expected_date')
                         and other['expected_date']!=s.get('expected_date')) for other in searches.values())
        c=dict(kind='PARSER_RESIDUAL',candidate_id=cid,line_id=s.get('line_id'),bbox=bbox,
               word_indices=ids,text=w['text'],ocr_confidence=w.get('confidence'),
               expected_date=s.get('expected_date'),conflict=conflict)
        request=dict(request_id=fingerprint([identity['source_digest'],identity['layout_revision'],bbox,ids]),
                     source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],
                     bbox=bbox,word_indices=ids,search_ids=[s['search_id']],candidate_ids=[cid],
                     gap_ids=s.get('gap_ids',[]),reason_codes=[s['status'],s['reason']],
                     state='DERIVED_UNCONSUMED_LANE_TOKEN')
        yield request,c,s


def atomic_requests(trace,identity,*,layout=None):
    """Split aggregate lane requests, attach exact candidate and optional ink check."""
    searches={s['search_id']:s for seq in trace['searches'] for s in seq}
    candidates={c['candidate_id']:c for c in trace['candidates']}
    result=[]
    supported=set()
    for request in trace['recovery_request']:
        bbox=box(request.get('bbox'));words=request.get('word_indices') or []
        need(bbox and request['source_digest']==identity['source_digest'] and request['layout_revision']==identity['layout_revision'] and
             request['request_id']==fingerprint([identity['source_digest'],identity['layout_revision'],bbox,words]),'request_identity_mismatch')
        need(all(s in searches for s in request['search_ids']),'request_search_missing')
        for cid in request['candidate_ids']:
            c=candidates.get(cid)
            need(c is not None,'request_candidate_missing')
            if not any(cid in searches[s].get('candidate_ids',[]) for s in request['search_ids']):
                continue
            if box(c.get('bbox')) and intersection(bbox,c['bbox'])>0:
                result.append((request,c,None));supported.add(cid)
        if not request['candidate_ids']:
            for sid in request['search_ids']:
                s=searches[sid]
                if not s.get('word_indices') and s.get('kind')=='expected_punch_lane' and s.get('status')=='NO_TOKEN_FOUND_IN_FROZEN_OCR':
                    result.append((request,None,s))
    # State the provenance of these derived atomic requests; they are not
    # asserted to have existed as standalone recovery_request records.
    for cid,c in candidates.items():
        if cid in supported or not box(c.get('bbox')):continue
        if c.get('kind')!='OCR_TOKEN_RECOVERY':continue
        linked=[s for s in searches.values() if cid in s.get('candidate_ids',[])]
        request=dict(request_id=fingerprint([identity['source_digest'],identity['layout_revision'],c['bbox'],c['word_indices']]),
                     source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],bbox=c['bbox'],
                     word_indices=c['word_indices'],search_ids=[s['search_id'] for s in linked],candidate_ids=[cid],
                     gap_ids=sorted({g for s in linked for g in s.get('gap_ids',[])}),reason_codes=[c.get('reason')],state='DERIVED_ATOMIC_POLICY_CANDIDATE')
        result.append((request,c,None))
    for s in searches.values():
        if s.get('kind')!='expected_punch_lane' or s.get('status')!='NO_TOKEN_FOUND_IN_FROZEN_OCR' or s.get('word_indices') or not box(s.get('search_bbox')) or not s.get('expected_date'):
            continue
        bbox=s['search_bbox']
        request=dict(request_id=fingerprint([identity['source_digest'],identity['layout_revision'],bbox,[]]),
                     source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],bbox=bbox,word_indices=[],
                     search_ids=[s['search_id']],candidate_ids=[],gap_ids=s.get('gap_ids',[]),reason_codes=[s['reason']],state='DERIVED_NO_TOKEN_INK_CHECK')
        result.append((request,None,s))
    if layout is not None:
        need(fingerprint(layout)==identity['layout_revision'],'request_layout_changed')
        result.extend(_unconsumed(searches,identity,layout,candidates))
    return result


def decide(page,layout,request,candidate,search):
    """Narrow admissible work; no semantic direction or absence assumptions."""
    eligibility=page_eligibility(page,{})
    if eligibility=='HOLD_NATIVE' and candidate and candidate.get('kind')!='OCR_TOKEN_RECOVERY':return 'PARSER_RECHECK_NATIVE'
    if eligibility:return 'HOLD_PAGE_LIMITATION'
    words={w['word_index']:w for w in layout['words']}
    if candidate is None:
        if not bound_lane(search) or search.get('status')!='NO_TOKEN_FOUND_IN_FROZEN_OCR' or search.get('word_indices'):return 'HOLD_UNBOUND_EMPTY_SLOT'
        bbox=box(search.get('search_bbox'))
        if not bbox or any(intersection(bbox,norm_bbox(w,layout))>0 for w in words.values()):
            return 'HOLD_EXISTING_TOKEN_OVERLAP'
        return 'CHECK_LOCAL_INK'
    ids=candidate.get('word_indices',[]);bbox=box(candidate.get('bbox'))
    if not ids or not bbox or any(i not in words for i in ids):return 'HOLD_CANDIDATE_GEOMETRY'
    ws=[words[i] for i in ids]
    union=[min(norm_bbox(w,layout)[0] for w in ws),min(norm_bbox(w,layout)[1] for w in ws),max(norm_bbox(w,layout)[2] for w in ws),max(norm_bbox(w,layout)[3] for w in ws)]
    if not all(abs(x-y)<1e-8 for x,y in zip(union,bbox)) or any(w.get('line_id')!=candidate['line_id'] for w in ws):
        return 'HOLD_CANDIDATE_GEOMETRY'
    if candidate.get('kind')=='PARSER_RESIDUAL':
        if (candidate['conflict'] or not bound_lane(search) or search['word_indices']!=ids
                or len(ids)!=1 or ws[0]['text']!=candidate['text']
                or search['line_id']!=candidate['line_id'] or search['expected_date']!=candidate['expected_date']):
            return 'HOLD_UNBOUND_PARSER_RESIDUAL'
        lane=search['search_bbox']
        if (bbox[0]<lane[0]-1e-8 or bbox[1]<lane[1]-1e-8
                or bbox[2]>lane[2]+1e-8 or bbox[3]>lane[3]+1e-8):
            return 'HOLD_CELL_BOUNDARY'
        return ocr_recovery_policy.rejected_clock_strategy(candidate['text'])
    disposition=candidate.get('disposition') or {}
    if disposition.get('covered'):return 'HOLD_REPRESENTED'
    if disposition.get('possible_value_ids') or disposition.get('event_ids') or disposition.get('priority') in ('LOW','HOLD'):
        return 'PARSER_RECHECK_ASSOCIATION'
    if QUALIFIER.search(str(candidate.get('text',''))) or candidate.get('kind')=='qualified_punch' or 'qualif' in candidate.get('kind','').lower():return 'HOLD_SEMANTIC_QUALIFIER'
    policy_candidates={c['word_index']:c for c in ocr_recovery_policy.candidates(layout)}
    selected=[policy_candidates[i] for i in ids if i in policy_candidates]
    if candidate.get('kind')=='OCR_TOKEN_RECOVERY':
        if len(ids)!=1 or len(selected)!=1 or selected[0]['original']!=candidate.get('text') or selected[0]['confidence']!=candidate.get('ocr_confidence'):
            return 'HOLD_OCR_POLICY_CHANGED'
        if selected[0]['priority']>4:return 'HOLD_NON_TEMPORAL_WORD'
    elif disposition.get('priority')!='HIGH' or not candidate.get('expected_date'):
        return 'HOLD_WEAK_GEOMETRIC_SUPPORT'
    raw=str(candidate.get('text','')).strip()
    if not selected:
        # High-confidence valid literal or qualified/causal text is a parser
        # association issue, not permission to rerun OCR.
        return 'PARSER_RECHECK_LITERAL' if ocr_recovery_policy.explicit_clock(raw,exact=True) else 'HOLD_HIGH_UNVALIDATED'
    if candidate.get('kind')!='OCR_TOKEN_RECOVERY' and not any(c['priority']<=3 for c in selected):
        return 'HOLD_WEAK_CLOCK_EVIDENCE'
    if len(ids)>2:return 'HOLD_MULTI_TOKEN_REGION'
    return 'LOCAL_OCR'


def make_identity(lot,ref,page,identity,request,candidate,search):
    layout=page['integration_context']['spatial_context']
    source=page['integration_context']['page']
    bbox=(candidate or search)['bbox'] if candidate else search['search_bbox']
    words=candidate['word_indices'] if candidate else []
    physical=[bbox[0]*layout['width'],bbox[1]*layout['height'],bbox[2]*layout['width'],bbox[3]*layout['height']]
    i=dict(lot=lot,ref=ref,source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],
           page_sha=identity['page_sha'],predecessor=identity['predecessor'],page_no=int(source['page_no']),
           request_id=request['request_id'],bbox_normalized=bbox,bbox=physical,word_indices=words,
           search_ids=request['search_ids'],candidate_ids=[candidate['candidate_id']] if candidate else [],
           gap_ids=request['gap_ids'],reason_codes=request['reason_codes'])
    i['roi_id']=fingerprint([i['source_digest'],i['layout_revision'],i['page_no'],bbox,words])
    return i


def previous_history(runs_root,targets):
    """Exact old token attempts; changed layout is a conservative overlap HOLD."""
    index=defaultdict(list)
    if not targets:return index
    for name in ('b1-row-token-recovery','b2-row-token-recovery'):
        root=Path(runs_root)/'diagnostics/d11-rollout-20261226'/name/'pages'
        for path in root.glob('*.json'):
            raw=json.loads(path.read_bytes());si=raw['selection_identity'];r=raw['result'];i=si['identity']
            key=(i['source_digest'],i['page_no'])
            if key not in targets:continue
            need(raw['checkpoint_sha256']==fingerprint({'selection_identity':si,'result':r}),'request_historical_checkpoint_tampered')
            verify(r)
            for cell in r['results']:
                if cell.get('readings'):
                    index[key].append(dict(source_digest=i['source_digest'],layout_revision=si['plan_layout_revision'],
                        region=dict(page_no=i['page_no'],bbox=cell['bbox'],word_indices=[cell['word_index']]),
                        receipt_sha256=raw['checkpoint_sha256'],original=cell['original'],status=cell['status']))
    return index


def geometry_layout(workspace,db,lot,page):
    layout=page['integration_context']['spatial_context'];geom=page['geometry'];angle=geom.get('rotation_ccw')
    if angle in (0,90,180,270) and layout.get('rotation_ccw',0)==angle:
        return {**layout,'rotation_ccw':angle},None
    proof=prove(workspace,db,lot,page)
    if proof['rotation_ccw_resolved']!=0:return None,proof
    return verified_render_layout(workspace,db,lot,page,proof),proof


def crop_check(pdf_page,layout,bbox):
    # CellReader pads its crop; screening uses only exact intended source
    # rectangle so adjacent ink cannot trigger OCR of an empty cell.
    _,angle=source_box(layout,pdf_page,bbox)
    w,h=pdf_page.rect.width,pdf_page.rect.height
    ow,oh=(h,w) if angle in (90,270) else (w,h)
    x0,y0,x1,y1=[v*(ow/layout['width'] if k%2==0 else oh/layout['height']) for k,v in enumerate(bbox)]
    rect={0:(x0,y0,x1,y1),90:(w-y1,x0,w-y0,x1),180:(w-x1,h-y1,w-x0,h-y0),270:(y0,h-x1,y1,h-x0)}[angle]
    clip=pymupdf.Rect(*rect)
    need(clip.width*clip.height<=10000,'request_oversized_crop')
    pix=pdf_page.get_pixmap(matrix=pymupdf.Matrix(3,3),clip=clip,colorspace=pymupdf.csGRAY,alpha=False)
    with Image.frombytes('L',(pix.width,pix.height),pix.samples) as im:
        arr=np.array(im.rotate(angle,expand=True) if angle else im)
    return dict(source_clip=list(clip),raster_sha256=hashlib.sha256(arr.tobytes()).hexdigest(),
                raster_shape=list(arr.shape),glyph_like_ink=bool(_glyphs(arr)),scope='not_proof_of_absence')


def receipt_view(receipt,path):
    verify(receipt);i=receipt['identity']
    need(receipt['schema']==SCHEMA,'request_receipt_schema')
    return dict(page_ref=i['ref'],lot=i['lot'],source_digest=i['source_digest'],layout_revision=i['layout_revision'],
                page_sha=i['page_sha'],predecessor=i['predecessor'],region=dict(bbox=i['bbox'],bbox_normalized=i['bbox_normalized'],
                word_indices=i['word_indices'],page_no=i['page_no'],task_id=i['roi_id']),status=receipt['status'],
                receipt_sha256=receipt['checksum'],file_sha256=file_digest(path),receipt_file=str(path),evidence=receipt['evidence'],
                reason_codes=i['reason_codes'],expected_gaps=receipt['expected_gaps'],trace=receipt['trace'],publication='none')


def iter_request_recovery_receipts(*,block,runs_root,revision):
    for path in sorted((output_root(runs_root,block)/'regions').glob('*.json')):
        yield receipt_view(json.loads(path.read_bytes()),path)
def region_key(i):
    return dict(source_digest=i['source_digest'],layout_revision=i['layout_revision'],
                region=dict(page_no=i['page_no'],bbox=i['bbox'],word_indices=i['word_indices']))


def attempt(workspace,live,page,task,reader,execute):
    i=task['identity']
    layout,orientation=geometry_layout(workspace,live,i['lot'],page)
    if layout is None:return 'HOLD_ORIENTATION',[],dict(approval_required=True,orientation=orientation),None
    # source_box pads by 15%; avoid capturing neighboring frozen words.
    b=i['bbox'];pad=max((b[3]-b[1])*.15,1);outer=[b[0]-pad,b[1]-pad,b[2]+pad,b[3]+pad]
    if not (0<=outer[0]<outer[2]<=layout['width'] and 0<=outer[1]<outer[3]<=layout['height']):
        return 'HOLD_EDGE',[],dict(approval_required=True),orientation
    for w in layout['words']:
        if w['word_index'] in i['word_indices']:continue
        wb=[w[k] for k in ('x0','y0','x1','y1')]
        if intersection(outer,wb)>.1*(wb[2]-wb[0])*(wb[3]-wb[1]):
            return 'HOLD_NEIGHBOR',[],dict(approval_required=True),orientation
    store=PDFSources(Path(workspace).resolve().parent/'sources');path=store.resolve(i['source_digest'])
    if path is None:return 'HOLD_SOURCE',[],dict(approval_required=True),orientation
    ink=None
    with pymupdf.open(path) as doc:
        need(1<=i['page_no']<=len(doc),'request_source_page')
        pdf_page=doc[i['page_no']-1];source_box(layout,pdf_page,b)
        if task['strategy']=='CHECK_LOCAL_INK':
            ink=crop_check(pdf_page,layout,b)
            if not ink['glyph_like_ink']:
                need(store.resolve(i['source_digest'])==path,'request_source_changed')
                return 'NO_GLYPH_LIKE_INK_UNVERIFIED',[],dict(ink_receipt=ink,approval_required=True,suggested_event=None),orientation
        if not execute:
            need(store.resolve(i['source_digest'])==path,'request_source_changed')
            return 'QUEUED_LOCAL_OCR',[],dict(ink_receipt=ink,approval_required=True),orientation
        readings=reader(pdf_page,layout,b)
    need(store.resolve(i['source_digest'])==path,'request_source_changed')
    need(len(readings)==2 and {r['variant'] for r in readings}=={'raw','contrast'},'request_incomplete_variants')
    evidence=literal_proposal(dict(direction=task.get('direction'),printed_date=task.get('printed_date')),readings)
    evidence['ink_receipt']=ink
    return 'PROPOSAL_REQUIRES_VISUAL_REVIEW',readings,evidence,orientation


def selected_tasks(tasks, selection):
    """Fail closed before OCR if any explicitly selected task is absent or changed."""
    if selection is None:return tasks
    wanted={(x['lot'],x['ref'],x['roi_id']):x for x in selection}
    need(len(wanted)==len(selection) and 1<=len(wanted)<=30,'request_selection_budget_or_duplicate')
    result=[]
    for t in tasks:
        i=t['identity'];key=(i['lot'],i['ref'],i['roi_id']);requested=wanted.get(key)
        if requested is None:continue
        identity_fields=('lot','ref','roi_id','source_digest','layout_revision','page_sha','predecessor','page_no','bbox_normalized','bbox','word_indices')
        trace_shas=[t['trace']['request_sha256'],*t['trace'].get('related_request_sha256',[])]
        need(t['strategy']==requested['strategy'] and t['strategy'] in ('LOCAL_OCR','CHECK_LOCAL_INK') and t['trace']['output_digest']==requested['output_digest'] and requested['request_sha256'] in trace_shas and all(i[k]==requested['identity'][k] for k in identity_fields),'request_selected_task_changed')
        result.append(t)
    need(len(result)==len(wanted),'request_selected_task_missing_or_stale')
    return result


def run_bounded(workspace,runs_root,block,analysis_db,job_id,*,max_new=30,max_seconds=120,max_pages=40,page_offset=0,focus='all',execute=False,reader=None,selection=None):
    """Bounded initial-trace processing; resume exact per-ROI immutable receipts."""
    need(block in analysis.BLOCKS and type(max_new) is int and 1<=max_new<=MAX_NEW and 1<=max_pages<=400 and type(page_offset) is int and page_offset>=0 and 0<max_seconds<=3600 and focus in ('all','ink','token'),'request_budget')
    workspace=Path(workspace);runs_root=Path(runs_root);home=output_root(runs_root,block)
    start=monotonic();counts=Counter();tasks=[];results=[]
    need(selection is None or (type(selection) is list and 1<=len(selection)<=min(30,max_pages,max_new) and page_offset==0 and focus=='all'),'request_selection_budget')
    with analysis.snapshot(analysis_db) as trace_db,analysis.snapshot(workspace) as live:
        j=trace_db.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,block)).fetchone()
        need(j is not None,'request_job_missing')
        revision=analysis.Workspace._revision(live)
        order="p.priority,p.lot,p.ref" if "priority" in {r[1] for r in trace_db.execute("PRAGMA table_info(pages)")} else "p.lot,p.ref"
        if selection is not None:
            keys=sorted({(x['lot'],x['ref']) for x in selection});pages=[]
            for lot,ref in keys:
                need(lot.startswith(block+'/'),'request_selection_cross_block')
                row=trace_db.execute("SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=? AND iteration_count>0 AND status IN ('HOLD','COMPLETE_ANALYSIS')",(job_id,lot,ref)).fetchone()
                need(row is not None,'request_selected_page_missing');pages.append(row)
        else:
            pages=trace_db.execute(f"""SELECT p.* FROM pages p WHERE p.job_id=? AND p.iteration_count>0
                        AND p.status IN ('HOLD','COMPLETE_ANALYSIS')
                        ORDER BY {order} LIMIT ? OFFSET ?""",(job_id,max_pages,page_offset)).fetchall()
        for row in pages:
            try:_,page,layout,identity=analysis.exact_page(live,row,{})
            except (ValueError,TypeError,KeyError):counts['HOLD_STALE_PAGE']+=1;continue
            if (identity['source_digest'],identity['layout_revision'])!=(row['source_digest'],row['layout_revision']):
                counts['HOLD_STALE_PAGE']+=1;continue
            if selection is not None and (page['geometry'].get('rotation_ccw') not in (0,90,180,270) or layout.get('rotation_ccw')!=page['geometry']['rotation_ccw']):
                counts['HOLD_UNBOUND_SELECTED_FRAME']+=1;continue
            trace,outcome=trace_evidence(trace_db,row,job_id,identity,j['policy_sha'])
            seen={}
            for request,candidate,search in atomic_requests(trace,identity):
                strategy=decide(page,layout,request,candidate,search)
                i=make_identity(row['lot'],row['ref'],page,identity,request,candidate,search)
                gaps=[dict(gap_id=g['gap_id'],gap_sha256=g.get('gap_fingerprint')) for g in trace['gaps']
                      if g['gap_id'] in request['gap_ids'] and box(g.get('bbox')) and intersection(i['bbox_normalized'],g['bbox'])>0]
                i['gap_ids']=[g['gap_id'] for g in gaps]
                linked_dates={x.get('expected_date') for seq in trace['searches'] for x in seq if candidate and x.get('search_id') in request['search_ids'] and x.get('line_id')==candidate.get('line_id') and set(i['word_indices'])<=set(x.get('word_indices',[])) and x.get('confidence',{}).get('semantic') in ('BOUND_ROW_DATE','BOUND_ROW_DATE_SUPPORTED_LANE') and x.get('expected_date')}
                printed_date=(candidate or search or {}).get('expected_date') or (next(iter(linked_dates)) if len(linked_dates)==1 else None)
                task=dict(identity=i,trace=dict(job_id=job_id,iteration=1,output_digest=outcome,request_sha256=fingerprint(request)),
                          expected_gaps=gaps,strategy=strategy,direction=(candidate or {}).get('possible_direction'),
                          printed_date=printed_date)
                if i['roi_id'] in seen:
                    existing=seen[i['roi_id']]
                    for g in gaps:
                        if g not in existing['expected_gaps']:existing['expected_gaps'].append(g)
                    for name in ('gap_ids','search_ids','candidate_ids','reason_codes'):
                        existing['identity'][name]=list(dict.fromkeys(existing['identity'][name]+i[name]))
                    existing['trace'].setdefault('related_request_sha256',[]).append(task['trace']['request_sha256'])
                    counts['DEFER_DUPLICATE_REGION']+=1
                else:
                    seen[i['roi_id']]=task;tasks.append(task)
    # Strong/low explicit candidate jobs first. Empty cells are screened only
    # after recognized weak tokens; no mass blank-cell OCR.
    ordered=sorted(selected_tasks(tasks,selection),key=lambda t:(0 if t['strategy']=='LOCAL_OCR' else 1 if t['strategy']=='CHECK_LOCAL_INK' else 2,t['identity']['roi_id']))
    actionable={'LOCAL_OCR','CHECK_LOCAL_INK'} if focus=='all' else {'CHECK_LOCAL_INK'} if focus=='ink' else {'LOCAL_OCR'}
    targets={(t['identity']['source_digest'],t['identity']['page_no']) for t in ordered if t['strategy'] in actionable}
    prior=[r for b in analysis.BLOCKS for adapter in (iter_recovery_receipts,iter_request_recovery_receipts)
           for r in adapter(block=b,runs_root=runs_root,revision=revision)]
    historic=previous_history(runs_root,targets)
    reader=reader or CellReader()
    lease=run_lease(home/'request-recovery.lock') if execute else nullcontext()
    with lease:
        for task in ordered:
            i=task['identity']
            if task['strategy'] not in ('LOCAL_OCR','CHECK_LOCAL_INK'):
                counts[task['strategy']]+=1;continue
            if task['strategy'] not in actionable:counts['DEFER_FOCUS']+=1;continue
            if monotonic()-start>=max_seconds or counts['NEW_OCR']+counts['QUEUED_LOCAL_OCR']>=max_new or counts['SCREENED_INK']>=max_new*3:
                counts['DEFER_BUDGET']+=1;continue
            key=region_key(i)
            path=home/'regions'/(fingerprint([i['lot'],i['ref'],i['roi_id']])+'.json')
            overlapping=[r for r in prior if collision(key,r)]
            if overlapping:
                exact=[r for r in overlapping if r['page_sha']==i['page_sha'] and r['predecessor']==i['predecessor'] and r['region']['bbox']==i['bbox']]
                counts['REUSE_PRIOR_RECEIPT' if exact else 'HOLD_PRIOR_PHYSICAL_OVERLAP']+=1
                continue
            older=historic.get((i['source_digest'],i['page_no']),[])
            if any(set(i['word_indices'])&set(r['region']['word_indices']) or intersection(i['bbox'],r['region']['bbox'])>0 for r in older):
                counts['HOLD_HISTORICAL_TOKEN_ALREADY_READ']+=1;continue
            with analysis.snapshot(workspace) as live,analysis.snapshot(analysis_db) as trace_db:
                need(analysis.Workspace._revision(live)==revision,'request_workspace_revision_changed')
                row=trace_db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(job_id,i['lot'],i['ref'])).fetchone()
                _,page,_,identity=analysis.exact_page(live,row,{})
                need(all(identity[k]==i[k] for k in ('source_digest','layout_revision','page_sha','predecessor')),'request_predecessor_changed')
                try:
                    status,readings,evidence,orientation=attempt(workspace,live,page,task,reader,execute)
                except (ValueError,KeyError,TypeError,OSError,RuntimeError) as exc:
                    if getattr(reader,'engine_error',None):raise
                    status,readings,evidence,orientation='HOLD_EXACT_READ',[],dict(approval_required=True,error=type(exc).__name__),None
            if task['strategy']=='CHECK_LOCAL_INK':counts['SCREENED_INK']+=1
            if readings:counts['NEW_OCR']+=1
            counts[status]+=1
            if execute:
                receipt=seal(dict(schema=SCHEMA,policy=policy(),identity=i,trace=task['trace'],expected_gaps=task['expected_gaps'],
                                  strategy=task['strategy'],status=status,readings=readings,evidence=evidence,orientation=orientation,publication='none'))
                if path.exists():need(verify(json.loads(path.read_bytes()))==receipt,'request_checkpoint_conflict')
                else:write(path,receipt)
                view=receipt_view(receipt,path);prior.append(view);results.append(view)
    with analysis.snapshot(workspace) as live:need(analysis.Workspace._revision(live)==revision,'request_revision_changed_after_checkpoint')
    return seal(dict(schema=SCHEMA,workspace_revision=revision,job_id=job_id,block=block,selected_pages=len(pages),
                     candidate_regions=len(tasks),page_offset=page_offset,focus=focus,counts=dict(counts),receipt_ids=[r['receipt_sha256'] for r in results],
                     seconds=round(monotonic()-start,3),publication='none'))
