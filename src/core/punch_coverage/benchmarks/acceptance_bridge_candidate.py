"""Label-blind bridge from sealed Workspace snapshots and proposal journals."""
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import zlib

import pymupdf
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import code_digest, file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.punch_coverage.contract import FRAME, check_box
from core.punch_coverage.benchmarks.coverage_acceptance import SCHEMA, sealed, validate_seal
from core.punch_coverage.benchmarks.holdout import freeze_predictions
from core.punch_coverage.benchmarks.metrics import event_key
from core.punch_coverage import visual_coverage_cli as visual_cli
from core.workspace import coverage_obligations as cov, global_parser_replay as replay
from core.workspace.orientation_binding import inverse
from core.semantic.models import event_pairing_status
from core.integration.revision_values import event_attributes

BRIDGE = 'astra.acceptance-bridge.v1'
PDF_FRAME = 'pdf_render_normalized_top_left'


def need(ok, reason):
    if not ok: raise ValueError(reason)


def unpack(raw):
    return json.loads(zlib.decompress(raw))


def readonly(path, stack):
    db=stack.enter_context(closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)))
    db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
    return db


def meta(db,key):
    r=db.execute('select value from meta where key=?',(key,)).fetchone()
    return json.loads(r[0]) if r else None


def keyed(packet):
    rows={r['sample_id']:r for r in packet['records']}
    need(len(rows)==len(packet['records']),'duplicate_sample')
    return rows


def validate_frozen(manifest,baseline):
    for packet in (manifest,baseline):validate_seal(packet)
    need(manifest['schema']==baseline['schema']==SCHEMA and baseline['manifest_id']==manifest['id'] and manifest['revision']==baseline['revision'],'frozen_scope_mismatch')
    m,b=keyed(manifest),keyed(baseline)
    need(set(m)==set(b),'baseline_scope_mismatch')
    return m,b


def visual_producer():
    p=Path(visual_cli.__file__)
    return code_digest([p,*[p.with_name(n) for n in ('visual_coverage.py','visual.py','missing_token_geometry.py','inventory.py','missing_token_shadow.py')]])


def open_journals(stack,rev,visual_paths,replay_paths,obligation_path):
    visuals={};replays={};obligation=None
    for path in visual_paths:
        db=readonly(path,stack);seal=meta(db,'seal');summary=meta(db,'summary')
        need(seal and seal['revision']==rev and seal['policy']==visual_cli.POLICY and seal['producer']==visual_producer(),'visual_producer_seal_mismatch')
        need(seal['block'] not in visuals,'duplicate_visual_scope')
        n=db.execute('select count(*) from pages').fetchone()[0]
        complete=bool(summary and summary['status']=='COMPLETE' and summary['processed']==summary['expected']==n)
        visuals[seal['block']]=(db,seal,complete,n)
    for path in replay_paths:
        db=readonly(path,stack);seal=meta(db,'identity')
        need(seal and seal['revision']==rev and seal['schema']==replay.SCHEMA and seal['parser']==replay.current_parser() and seal['composition']==replay.POLICY and seal['replay_code']==file_digest(Path(replay.__file__)),'replay_producer_seal_mismatch')
        need(seal['selection'] not in replays,'duplicate_replay_scope')
        n,p=db.execute('select count(*),coalesce(sum(pages),0) from documents').fetchone()
        replays[seal['selection']]=(db,seal,n==seal['documents'] and p==seal['pages'],n)
    if obligation_path:
        db=readonly(obligation_path,stack);seal=meta(db,'seal');summary=meta(db,'summary')
        need(seal and seal['revision']==rev and seal['schema']==cov.SCHEMA and seal['producer']==cov.policy_digest(),'obligation_producer_seal_mismatch')
        need(all(s in [v[1] for v in visuals.values()] for s in seal['visual']) and all(s in [v[1] for v in replays.values()] for s in seal['replay']),'obligation_upstream_seal_mismatch')
        n=db.execute('select count(*) from pages').fetchone()[0]
        complete=bool(summary and summary['processed']==summary['expected_pages']==n and not seal.get('selection') and not seal.get('block') and all(int(w)==visuals[b][3] and visuals[b][2] for b,w in seal['visual_watermark']) and all(int(w)==replays[b][3] and replays[b][2] for b,w in seal['replay_watermark']))
        obligation=(db,seal,complete,n)
    return visuals,replays,obligation


def ready_events(page):
    events=[]
    for e in page['entities']:
        if e['type']=='event' and not e.get('excluded') and event_pairing_status(e)=='READY':
            a=event_attributes(e);item=dict(date=a['date'],time=a['time'],direction=a['direction'],id=e['id'],origin=e.get('provenance',{}).get('origin'))
            event_key(item);events.append(item)
    return events


def source_page(sel,store):
    if not store.path(sel['source_digest']).is_file():return None
    p=store.resolve(sel['source_digest']);need(p is not None,'source_pdf_unverified')
    with pymupdf.open(p) as pdf:
        need(1<=int(sel['page_no'])<=len(pdf),'source_page_mismatch')
        page=pdf[int(sel['page_no'])-1];return (page.rect.width,page.rect.height,page.rotation)


def exact_frame(sel,page,pdf_frame):
    i=cov.binding(sel['lot'],sel['ref'],page)
    need(i['source_digest']==sel['source_digest'] and i['layout_revision']==sel['layout_revision'] and i['page_no']==sel['page_no'],'canonical_page_identity_mismatch')
    i['frame_verified']=False
    lay=(page.get('integration_context') or {}).get('spatial_context') or {}
    if pdf_frame is None or i['frame']!=FRAME or i['rotation_ccw']!=sel['rotation_ccw'] or any(lay.get(k) or page['geometry'].get(k) for k in ('ocr_deskew_degrees','deskew_angle','deskew_degrees','deskew')):return i
    w,h,_=pdf_frame
    if i['rotation_ccw'] in (90,270):w,h=h,w
    i['frame_verified']=isinstance(i['width'],(int,float)) and isinstance(i['height'],(int,float)) and abs(i['width']-w)<=1 and abs(i['height']-h)<=1
    return i


def bound_visual(row,identity,detail_sha):
    if row is None:return 'NOT_RUN',None,False
    status,stored_sha,raw=row;need(stored_sha==detail_sha,'visual_detail_mismatch')
    report=unpack(raw);need(status==report['status'],'visual_status_mismatch')
    vi=report.get('identity')
    if not vi:return status,report,False
    need(vi['source_digest']==identity['source_digest'] and vi['page_no']==identity['page_no'] and vi['page_key']==fingerprint([identity['lot'],identity['ref']]),'visual_identity_mismatch')
    if not report.get('frame_bound'):
        need(not identity['layout_revision'] or vi['layout_revision']==identity['layout_revision'],'visual_unbound_layout_mismatch')
        return status,report,False
    need(report['coordinate_frame']==FRAME and all(vi[k]==identity[k] for k in ('layout_revision','rotation_ccw','width','height')),'visual_frame_mismatch')
    return status,report,identity['frame_verified']


def get_replay(db,sel,doc,detail,live,baseline_events):
    if db is None:return baseline_events,'NOT_RUN','producer_missing',None
    row=db.execute('select status,receipt,candidate,details from documents where lot=? and doc=?',(sel['lot'],doc)).fetchone()
    if not row:return baseline_events,'NOT_RUN','document_pending',None
    if row[0]!='REPLAYED':return baseline_events,'NOT_RUN','document_hold',None
    receipt,candidate,details=map(unpack,row[1:]);r=[x for x in receipt['receipts'] if x['ref']==sel['ref']]
    need(len(r)==1 and receipt['publication']=='PROPOSAL_ONLY' and receipt['source_digest']==sel['source_digest'] and receipt['candidate_digest']==fingerprint(candidate) and candidate['source_digest']==sel['source_digest'],'replay_document_seal_mismatch')
    r=r[0];new=details[sel['ref']];old=detail['page'];page=new['page']
    need(r['source_digest']==sel['source_digest'] and r['layout_revision']==sel['layout_revision'] and r['baseline_detail_sha']==fingerprint(detail) and r['candidate_detail_sha']==fingerprint(new) and replay.delta(old,page)==r['effective'],'replay_page_seal_mismatch')
    need(page['page_record']['source_digest']==sel['source_digest'] and int(page['page_record']['page_no'])==sel['page_no'] and page['geometry']['layout_revision']==sel['layout_revision'] and page['integration_context']['page']['source_digest']==sel['source_digest'],'replay_effective_identity_mismatch')
    live.row_factory=sqlite3.Row
    try:sources=replay.Workspace._sources(None,live,sel['lot'],doc)
    finally:live.row_factory=None
    need(receipt['source_rows_digest']==fingerprint(sources) and set(r['sources'])=={s['id'] for s in sources if s['ref']==sel['ref']},'replay_source_binding_mismatch')
    return ready_events(page),'REPLAYED','isolated_effective_simulation',fingerprint(r)


def obligation_signal(row,identity,detail_sha,visual_bound):
    if row is None:return 'NOT_RUN',[],[],dict(unbound=0,localized=0,indeterminate=0)
    status,stored_sha,raw=row;need(stored_sha==detail_sha,'obligation_detail_mismatch')
    obj=unpack(raw);i=obj['identity'];need(status==obj['status'] and obj['publication']=='PROPOSAL_ONLY' and not obj['coverage_complete_claimed'] and all(i.get(k)==identity.get(k) for k in ('lot','ref','source_digest','page_no','page_sha','layout_revision','rotation_ccw','frame','width','height')),'obligation_identity_mismatch')
    regions=[];boxes=[];unbound=0;indeterminate=0
    for item in obj['obligations']:
        # Only explicit OPEN obligations (not HOLD/indeterminate inventory) are positive signals.
        if item['status']!='OPEN':
            indeterminate+=1
            if (item.get('trace') or {}).get('unbound_raster_bbox') is not None:unbound+=1
            continue
        b=item.get('bbox');rid=item['id'];eid=item['evidence_id']
        regions.append(dict(region_id=rid,evidence_id=eid,status='SUSPECT',reason=item['reason'],producer=item.get('producer')))
        if b is None:continue
        if not visual_bound:unbound+=1;continue
        boxes.append(tuple(check_box(inverse(check_box(b),identity['rotation_ccw']))))
    boxes=[list(b) for b in sorted(set(boxes))]
    return ('SUSPECT' if regions else 'INDETERMINATE'),regions,boxes,dict(unbound=unbound,localized=len(boxes),indeterminate=indeterminate)


def candidate_packet(manifest,baseline,workspace,sources,visual_paths=(),replay_paths=(),obligation_path=None,*,allow_partial=False,limit=None):
    selected,old=validate_frozen(manifest,baseline);rev=manifest['revision'];store=PDFSources(sources)
    need(limit is None or allow_partial and limit>0,'limit_requires_partial_mode')
    rows=[];counts=Counter()
    with progress_operation(f'Acceptance candidate | revision={rev}') as progress, ExitStack() as stack:
        live=readonly(workspace,stack);need(int(live.execute("select value from metadata where key='revision'").fetchone()[0])==rev,'workspace_revision_mismatch')
        visuals,replays,obligation=open_journals(stack,rev,visual_paths,replay_paths,obligation_path)
        all_complete=bool(obligation and obligation[2] and all(x[2] for x in visuals.values()) and all(x[2] for x in replays.values()))
        need(allow_partial or all_complete,'candidate_requires_completed_journals')
        progress.phase('Acceptance candidate | verify exact sample evidence',total=len(selected) if limit is None else min(limit,len(selected)))
        for n,(sid,sel) in enumerate(selected.items()):
            if limit is not None and n>=limit:break
            b=old[sid];out={k:sel[k] for k in ('sample_id','source_digest','page_no','layout_revision')}
            out.update(events=[],signal='NOT_RUN',detection_signal='NOT_RUN',replay_status='NOT_RUN',baseline_status=b['status'],inventory_exhaustive=False,regions=[],candidate_boxes=[],coordinate_frame=PDF_FRAME,coverage_complete_claimed=False)
            if b['status']=='FROZEN':
                need(dict(freeze_predictions(live,sel),status='FROZEN')==b,'baseline_snapshot_mismatch')
                row=live.execute('select d.payload,p.doc from detail_projection d join pages p using(lot,ref) where d.lot=? and d.ref=?',(sel['lot'],sel['ref'])).fetchone();need(row is not None,'missing_workspace_detail')
                raw,doc=row;need(doc==sel['doc_key'],'workspace_document_identity_mismatch');detail=unpack(raw);detail_sha=sha256(raw).hexdigest();pdf_frame=source_page(sel,store);identity=exact_frame(sel,detail['page'],pdf_frame);out['detail_sha256']=detail_sha
                if pdf_frame is None:
                    out.update(events=b['stages']['effective']['events'],replay_reason='source_pdf_missing',source_status='MISSING')
                    rows.append(out);counts['signal_NOT_RUN']+=1;counts['replay_NOT_RUN']+=1;counts['source_missing']+=1;progress.advance();continue
                out.update(source_status='VERIFIED',pdf_render_size=list(pdf_frame[:2]),pdf_rotation=pdf_frame[2])
                block=sel['lot'].split('/')[0];v=visuals.get(block) or visuals.get(None);rep=replays.get(block) or replays.get(None)
                vr=v[0].execute('select status,detail_sha,payload from pages where lot=? and ref=?',(sel['lot'],sel['ref'])).fetchone() if v else None
                vs,_,bound=bound_visual(vr,identity,detail_sha)
                out['visual_status']=vs;out['localization_frame_verified']=bound
                orow=obligation[0].execute('select status,detail_sha,payload from pages where lot=? and ref=?',(sel['lot'],sel['ref'])).fetchone() if obligation else None
                signal,regions,boxes,local=obligation_signal(orow,identity,detail_sha,bound)
                events,replay_status,reason,receipt_sha=get_replay(rep[0] if rep else None,sel,doc,detail,live,b['stages']['effective']['events'])
                out.update(events=events,replay_status=replay_status,replay_reason=reason,replay_receipt_sha256=receipt_sha,signal=signal,detection_signal=signal,regions=regions,candidate_boxes=boxes,localization=local,obligation_status=orow[0] if orow else 'NOT_RUN')
            else:out['replay_reason']='baseline_unbound'
            rows.append(out);counts['signal_'+out['signal']]+=1;counts['replay_'+out['replay_status']]+=1;counts['localization_frame_verified']+=bool(out.get('localization_frame_verified'));counts['candidate_boxes']+=len(out['candidate_boxes']);counts['unbound_candidate_regions']+=out.get('localization',{}).get('unbound',0);counts['indeterminate_obligations']+=out.get('localization',{}).get('indeterminate',0);progress.advance()
        progress.finish(details=f'sealed sample records={len(rows)} | {dict(counts)}')
    return sealed(dict(schema=SCHEMA,bridge=BRIDGE,bridge_producer=file_digest(Path(__file__)),mode='FULL_PROPOSAL_ONLY' if all_complete and limit is None else 'PARTIAL_DIAGNOSTIC_ONLY',manifest_id=manifest['id'],baseline_id=baseline['id'],revision=rev,records=rows,counts=dict(counts),upstream=dict(visual=[dict(seal=x[1],complete=x[2],rows=x[3]) for x in visuals.values()],replay=[dict(seal=x[1],complete=x[2],rows=x[3]) for x in replays.values()],obligations=dict(seal=obligation[1],complete=obligation[2],rows=obligation[3]) if obligation else None),publication='none',coverage_complete_claimed=False))
