"""Exact-source derived orientation evidence; never mutate frozen Extract or Parser."""
from collections import Counter
import hashlib
import json
from pathlib import Path
from statistics import median
from functools import lru_cache

import cv2
import numpy as np
import pymupdf

from core.documents.pdf_sources import PDFSources
from core.documents import ocr_recovery_policy
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace.geometry_recovery import need,seal,verify,page_eligibility
from core.semantic.models import event_pairing_status
from core.integration.revision_values import event_attributes
from core.workspace.geometry_recovery_high import GATES,FAMILIES,CAUSAL,CLOCK,COMPACT,direction as high_direction

SCHEMA='nursind.orientation_binding.v1'


@lru_cache(maxsize=1)
def policy():
    return fingerprint([SCHEMA,file_digest(Path(__file__)),cv2.__version__,pymupdf.VersionBind])


def geometry_digest(layout):
    """Text-only overlays may differ; every physical word and line must agree."""
    return fingerprint([layout['page_no'],layout['width'],layout['height'],layout.get('rotation_ccw'),
        layout.get('ocr_deskew_degrees'),
        [[w.get(k) for k in ('word_index','line_id','x0','y0','x1','y1')] for w in layout['words']],
        [[line.get(k) for k in ('line_id','word_indices','x0','y0','x1','y1')] for line in layout['lines']]])


def exact_extract(workspace,db,lot,page):
    ctx=page['integration_context'];source=ctx['page'];layout=ctx['spatial_context'];geom=page['geometry']
    root=Path(workspace).resolve().parent
    original=(root.parent/page['page_record']['source_doc_json']).resolve()
    need(original.is_relative_to(root) and original.is_relative_to((root/lot/'documents').resolve())
         and original.is_file() and not original.is_symlink(),'orientation_extract_path')
    raw_bytes=original.read_bytes();raw_sha=hashlib.sha256(raw_bytes).hexdigest();raw=json.loads(raw_bytes)
    file_id=source['source_file_id'];sha=source['source_digest'];number=int(source['page_no'])
    row=db.execute("SELECT state,result FROM checkpoint_units WHERE lot=? AND step='extract_documents' AND unit=?",(lot,file_id)).fetchone()
    need(row is not None and row[0]=='completed','orientation_extract_checkpoint_missing')
    checkpoint=json.loads(row[1]);receipt=checkpoint['result'];metadata=raw['extraction']
    artifacts=[a for a in checkpoint['artifacts'] if Path(a['artifact']).resolve()==original]
    need(len(artifacts)==1 and artifacts[0]['sha256']==raw_sha and receipt['source_sha256']==sha==metadata['source_sha256']
         and raw['source']['file_id']==file_id==receipt['file_id'] and receipt['ocr_version']==metadata['signature']
         and (receipt.get('artifact_source_revision') is None or receipt['artifact_source_revision']==metadata.get('source_revision'))
         and receipt['doc_json']==original.relative_to((root/lot/'documents').resolve()).as_posix()
         and raw.get('schema_version')=='text_layout_v1','orientation_extract_receipt_mismatch')
    raw_rows=[p for p in metadata['pages'] if int(p['page_no'])==number]
    raw_layouts=[l for l in raw['layout']['pages'] if int(l['page_no'])==number]
    need(len(raw_rows)==len(raw_layouts)==1 and fingerprint(layout)==geom['layout_revision']
         and geometry_digest(raw_layouts[0])==geometry_digest(layout) and not source.get('source_mismatch'),'orientation_geometry_changed')
    raw_layout=raw_layouts[0];meta=raw_rows[0]
    need(len({w['word_index'] for w in layout['words']})==len(layout['words']),'orientation_duplicate_word_ids')
    need(raw_layout.get('rotation_ccw') is None and layout.get('rotation_ccw') is None and geom.get('rotation_ccw') is None,'orientation_not_missing')
    need(not raw_layout.get('ocr_deskew_degrees') and not layout.get('ocr_deskew_degrees')
         and not any(geom.get(k) or layout.get(k) for k in ('deskew','deskew_angle','deskew_degrees')),'orientation_unsupported_transform')
    return dict(raw_artifact_sha256=raw_sha,extract_checkpoint_sha256=fingerprint(checkpoint),raw_layout_sha256=fingerprint(raw_layout),
                geometry_sha256=geometry_digest(layout),text_overlay=raw_layout!=layout,producer_signature=metadata['signature'],
                artifact_source_revision=metadata.get('source_revision'),extract_engine=metadata.get('engine'),
                extract_schema=raw['schema_version'],page_provenance=meta.get('ocr_provenance'),method=meta.get('method'))


def inverse(b,a):
    x,y,z,t=b
    return {0:(x,y,z,t),90:(1-t,x,1-y,z),180:(1-z,1-t,1-x,1-y),270:(y,1-z,t,1-x)}[a]
def box(w,W,H):
    a,b,c,d=[w[k] for k in ('x0','y0','x1','y1')]
    if 0<=a<c<=W and 0<=b<d<=H:return (a/W,b/H,c/W,d/H)
def centre(b):return ((b[0]+b[2])/2,(b[1]+b[3])/2)
def area(b):return (b[2]-b[0])*(b[3]-b[1])
def iou(a,b):
    v=max(0,min(a[2],b[2])-max(a[0],b[0]))*max(0,min(a[3],b[3])-max(a[1],b[1]))
    return v/(area(a)+area(b)-v) if v else 0
def allowed(layout,page):
    out=[]
    for a in (0,90,180,270):
        w,h=(page.rect.height,page.rect.width) if a in (90,270) else (page.rect.width,page.rect.height)
        if abs(layout['width']/w-1)<.015 and abs(layout['height']/h-1)<.015:out.append(a)
    return out
def native(layout,page,angles):
    W,H=layout['width'],layout['height'];words=layout['words']
    old={}
    for w in words:
        b=box(w,W,H);t=str(w['text']).casefold().strip()
        if b and len(t)>=3:old.setdefault(t,[]).append(b)
    actual={}
    for w in page.get_text('words'):
        t=str(w[4]).casefold().strip();b=pymupdf.Rect(w[:4])*page.rotation_matrix
        if not b.is_empty and len(t)>=3:
            actual.setdefault(t,[]).append((b.x0/page.rect.width,b.y0/page.rect.height,b.x1/page.rect.width,b.y1/page.rect.height))
    pairs=[(old[t][0],actual[t][0]) for t in old if len(old[t])==1 and len(actual.get(t,[]))==1]
    result=[]
    for angle in angles:
        good=[];ious=[]
        for a,b in pairs:
            a=inverse(a,angle);c,d=centre(a),centre(b)
            m=iou(a,b);ious.append(m)
            if m>=.35 and abs(c[0]-d[0])<=.004 and abs(c[1]-d[1])<=.004:good.append(a)
        quadrants=len({(int(centre(b)[0]>=.5),int(centre(b)[1]>=.5)) for b in good})
        result.append(dict(angle=angle,pairs=len(pairs),matched=len(good),fraction=round(len(good)/max(1,len(pairs)),4),quadrants=quadrants,median_iou=round(median(ious),4) if ious else None))
    result.sort(key=lambda x:x['matched'],reverse=True)
    top=result[0] if result else {}
    second=result[1]['matched'] if len(result)>1 else 0
    bound=bool(top and top['matched']>=8 and top['fraction']>=.7 and top['quadrants']>=2 and top['matched']-second>=6)
    return dict(status='NATIVE_EXACT_BINDING' if bound else 'HOLD_NATIVE_AMBIGUITY',rotation_ccw=top['angle'] if bound else None,scores=result)
def raster(layout,page,angles):
    pix=page.get_pixmap(matrix=pymupdf.Matrix(1.7,1.7),colorspace=pymupdf.csGRAY,alpha=False)
    gray=np.frombuffer(pix.samples,dtype=np.uint8).reshape((pix.height,pix.width))
    h,w=gray.shape
    _,ink=cv2.threshold(gray,0,1,cv2.THRESH_BINARY_INV|cv2.THRESH_OTSU)
    # Remove long rules, retaining glyphs.
    hl=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((1,max(20,w//12)),np.uint8))
    vl=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((max(20,h//12),1),np.uint8))
    ink=cv2.subtract(ink,cv2.bitwise_or(hl,vl))
    integ=cv2.integral(ink,sdepth=cv2.CV_32S)
    def stat(b):
        x0,y0,x1,y1=b
        x0=max(0,min(w,int(round(x0*w))));x1=max(0,min(w,int(round(x1*w))))
        y0=max(0,min(h,int(round(y0*h))));y1=max(0,min(h,int(round(y1*h))))
        a=(x1-x0)*(y1-y0)
        if a<=0:return 0,0
        n=int(integ[y1,x1])-int(integ[y1,x0])-int(integ[y0,x1])+int(integ[y0,x0])
        return n,a
    # Stratified high-confidence anchors distributed through the page, not
    # targeted missing candidate or coincident adjacent punch tuple.
    groups={};seen_boxes=set()
    W,H=layout['width'],layout['height']
    for word in layout['words']:
        b=box(word,W,H);c=word.get('confidence');text=str(word.get('text',''))
        if not (b and isinstance(c,(int,float)) and c>=85 and len(text.strip())>=2 and (b[2]-b[0])*W>=5 and (b[3]-b[1])*H>=3):continue
        if b in seen_boxes:continue
        seen_boxes.add(b)
        x,y=centre(b);key=(min(3,int(x*4)),min(5,int(y*6)))
        groups.setdefault(key,[]).append((word,b))
    anchors=[]
    for key in sorted(groups):
        # Stable diverse anchors, no selection based on raster match score.
        v=sorted(groups[key],key=lambda x:fingerprint([x[0]['word_index'],layout['page_no']]))
        anchors.extend(v[:4])
    result=[]
    for angle in angles:
        support=[];contr=[];dens=[];matched_quadrants=set()
        for word,b in anchors:
            b=inverse(b,angle);n,a=stat(b)
            if a<5:continue
            bw,bh=b[2]-b[0],b[3]-b[1]
            # Pad in actual source pixels by half of the short glyph dimension.
            p=.45*min(bw*w,bh*h);px=p/w;py=p/h
            expanded=(b[0]-px,b[1]-py,b[2]+px,b[3]+py)
            nn,aa=stat(expanded);inside=n/a;outer=(nn-n)/max(1,aa-a);dens.append(inside)
            score=(inside-outer)/max(.015,inside+outer);contr.append(score)
            ok=inside>=.045 and score>=.18
            support.append(ok)
            if ok:matched_quadrants.add((int(centre(b)[0]>=.5),int(centre(b)[1]>=.5)))
        result.append(dict(angle=angle,anchors=len(support),matched=sum(support),fraction=round(sum(support)/max(1,len(support)),4),quadrants=len(matched_quadrants),median_contrast=round(median(contr),4) if contr else 0,median_density=round(median(dens),4) if dens else 0))
    result.sort(key=lambda x:(x['fraction'],x['median_contrast']),reverse=True)
    top=result[0] if result else {};other=result[1] if len(result)>1 else dict(fraction=0,median_contrast=0)
    strong=bool(top and top['anchors']>=24 and top['fraction']>=.65 and top['quadrants']>=3 and top['median_contrast']>=.28
                and top['fraction']-other['fraction']>=.18 and top['median_contrast']-other['median_contrast']>=.12)
    return dict(status='RASTER_STRONG_GEOMETRIC_SUPPORT_REQUIRES_VISUAL_RECEIPT' if strong else 'HOLD_RASTER_AMBIGUITY',
                proposed_rotation_ccw=top['angle'] if strong else None,scores=result,raster_sha256=hashlib.sha256(pix.samples).hexdigest(),
                raster_size=[w,h],raster_scale=1.7,anchor_indices=[x[0]['word_index'] for x in anchors])



def prove(workspace,db,lot,page):
    """Bind missing historical zero relative to PDF display orientation, not infer attendance."""
    ctx=page['integration_context'];source=ctx['page'];layout=ctx['spatial_context']
    number=int(source['page_no']);sha=source['source_digest'];revision=page['geometry']['layout_revision']
    identity=dict(lot=lot,ref=page['page_ref'],source_digest=sha,page_no=number,layout_revision=revision,policy=policy())
    try:
        witness=exact_extract(workspace,db,lot,page)
        path=PDFSources(Path(workspace).resolve().parent/'sources').resolve(sha)
        need(path is not None,'orientation_pdf_missing')
        with pymupdf.open(path) as doc:
            need(1<=number<=len(doc),'orientation_page_number')
            p=doc[number-1];angles=allowed(layout,p)
            # Zero and the 180-degree negative control must both be dimensionally possible.
            need(0 in angles and 180 in angles,'orientation_no_zero_control')
            method=witness['method']
            if method in ('normal','text','native','digital','native_text'):
                evidence=native(layout,p,angles);selected=evidence.get('rotation_ccw')
                valid=evidence['status']=='NATIVE_EXACT_BINDING' and selected==0
                kind='NATIVE_EXACT_ZERO'
            elif method=='ocr':
                cv2.setNumThreads(1)
                evidence=raster(layout,p,angles);selected=evidence.get('proposed_rotation_ccw')
                valid=evidence['status'].startswith('RASTER_STRONG_GEOMETRIC_SUPPORT') and selected==0
                kind='RASTER_EXACT_GEOMETRY_ZERO'
            else:raise ValueError('orientation_unsupported_method')
            result=dict(schema=SCHEMA,identity=identity,witness=witness,evidence=evidence,
                allowed_angles=angles,pdf_rotation=p.rotation,pdf_dimensions=[p.rect.width,p.rect.height],
                status=kind if valid else 'HOLD_ORIENTATION_AMBIGUITY',rotation_ccw_resolved=0 if valid else None,
                scope='coordinate_binding_only')
        need(PDFSources(Path(workspace).resolve().parent/'sources').resolve(sha)==path,'orientation_pdf_changed')
    except (ValueError,TypeError,KeyError,OSError,RuntimeError,IndexError) as exc:
        result=dict(schema=SCHEMA,identity=identity,status='HOLD_EXACT_INPUT',rotation_ccw_resolved=None,reason=str(exc)[:160],scope='coordinate_binding_only')
    return seal(result)


def verified_render_layout(workspace,db,lot,page,receipt):
    """Revalidate exact proof; provide only an ephemeral reader layout copy."""
    verify(receipt)
    need(receipt==prove(workspace,db,lot,page) and receipt['rotation_ccw_resolved']==0,
         'orientation_proof_stale_or_ambiguous')
    layout=page['integration_context']['spatial_context']
    return {**layout,'rotation_ccw':0}


def high_rotation_candidate(page,c,gap,record):
    if not record:return False
    source=page['integration_context']['page']
    gates=record.get('gates',{})
    valid=ocr_recovery_policy.explicit_clock(c['text'],exact=True)
    layout=page['integration_context']['spatial_context']
    ws={w['word_index']:w for w in layout['words']}
    return bool(record.get('effective_page_sha256')==fingerprint(page) and record.get('source_digest')==source['source_digest']
        and record.get('layout_revision')==page['geometry']['layout_revision'] and record.get('raw')==c['text']
        and record.get('confidence')==c['confidence'] and record.get('family') in FAMILIES
        and record.get('printed_date')==c['date'] and record.get('line_id')==c['line_id']
        and record.get('word_indices')==c['word_indices'] and record.get('bbox')==c['bbox']
        and set(gates)==GATES and gates.get('known_rotation') is False and all(v is True for k,v in gates.items() if k!='known_rotation')
        and record.get('rotation_ccw') is None and record.get('source_method') in ('OCR_EXACT_EXTRACT_RECEIPT','OCR_FROZEN_ENGINE')
        and record.get('page_kind')=='events_table' and c.get('possible_direction')==record.get('direction')
        and high_direction(c,layout)==(record.get('direction'),record.get('direction_method'))
        and not (valid and valid[3]) and not CLOCK.fullmatch(c['text'].strip()) and not CAUSAL.match(c['text'].strip())
        and (record['family']!='COMPACT_NUMERIC_CLOCK_LIKE' or COMPACT.fullmatch(c['text'].strip()))
        and all(type(ws[idx].get('confidence')) in (int,float) and 65<=ws[idx]['confidence']<=100 for idx in c['word_indices'])
        and gap['geometry_evidence']['disposition'].get('priority')=='HIGH')


def local_plan(workspace,db,lot,page,receipt,geometry_gaps,historical_record,*,high_records=()):
    """Plan smallest ROI with a derived zero binding, no OCR or semantic assertion."""
    layout=verified_render_layout(workspace,db,lot,page,receipt)
    source=page['integration_context']['page'];geom=page['geometry'];sha=fingerprint(page)
    words={w['word_index']:w for w in layout['words']}
    records={tuple(i['candidate']['word_indices']):i for i in (historical_record or {}).get('candidates',[])}
    history_exact=bool(historical_record and historical_record.get('source_digest')==source['source_digest']
                       and historical_record.get('layout_revision')==geom['layout_revision'])
    result=[];page_hold=page_eligibility(page,historical_record or {})
    for gap in geometry_gaps:
        e=gap['geometry_evidence'];c=e['candidate'];d=e['disposition'];ids=c['word_indices'];raw=c['bbox']
        need(e['effective_page_sha256']==sha and e['source_digest']==source['source_digest']
             and e['layout_revision']==geom['layout_revision'] and gap['anchor']['layout_revision']==geom['layout_revision'],'orientation_candidate_changed')
        selected=[words[i] for i in ids];canonical=[min(w['x0'] for w in selected),min(w['y0'] for w in selected),max(w['x1'] for w in selected),max(w['y1'] for w in selected)]
        need(canonical==raw and all(w.get('line_id')==c['line_id'] for w in selected),'orientation_roi_changed')
        lane=c['evidence']['lane'];confidence=c.get('confidence');literal=c['text'].strip();status='queued'
        valid_clock=ocr_recovery_policy.explicit_clock(literal,exact=True)
        old=records.get(tuple(ids))
        old_matches=bool(old and old['candidate']['bbox']==raw and old['candidate']['text']==c['text'])
        high_matches=[r for r in high_records if high_rotation_candidate(page,c,gap,r)]
        high_ok=len(high_matches)==1
        if page_hold:status=page_hold
        elif gap['reason']!='suspected_unrecognized_punch' or d.get('covered') or d.get('priority') in ('LOW','HOLD') or d.get('possible_value_ids') or d.get('event_ids'):status='HOLD_SEMANTIC_OR_OCCUPIED'
        elif not history_exact or not old_matches:status='HOLD_UNKNOWN_HISTORICAL_INPUT'
        elif not high_ok and (not isinstance(confidence,(int,float)) or not 0<=confidence<65):
            status='PARSER_ONLY_LITERAL' if valid_clock and valid_clock[3] else 'HOLD_HIGH_OR_NATIVE'
        elif len(set(lane.get('peer_lines',[]))-{c['line_id']})<3 or lane.get('support') not in ('header_plus_peer','repeated_explicit_lane') or not c.get('date'):status='HOLD_WEAK_ROW'
        elif sum(ch.isdigit() for ch in literal)<2 and not ocr_recovery_policy.glyph_clock(literal):status='HOLD_NONCLOCK_SHAPE'
        # Strong row/date and exact token geometry are enough to reread; unknown
        # direction remains unknown until an explicit literal E/U is observed.
        hints=set(c.get('possible_clock_cores') or [])
        if status=='queued' and any(a['date']==c['date'] and a['time'] in hints for a in (event_attributes(x) for x in page['entities'] if x['type']=='event' and not x.get('excluded') and event_pairing_status(x)=='READY')):status='HOLD_POSSIBLE_VALUE'
        if status=='queued':
            pad=max((raw[3]-raw[1])*.15,1);region=[raw[0]-pad,raw[1]-pad,raw[2]+pad,raw[3]+pad]
            if not (0<=region[0] and 0<=region[1] and region[2]<=layout['width'] and region[3]<=layout['height']):status='HOLD_EDGE_CLIP'
            for w in layout['words']:
                if w['word_index'] in ids:continue
                b=[w[k] for k in ('x0','y0','x1','y1')]
                intersection=max(0,min(b[2],region[2])-max(b[0],region[0]))*max(0,min(b[3],region[3])-max(b[1],region[1]))
                if intersection>.1*(b[2]-b[0])*(b[3]-b[1]):status='HOLD_NEIGHBOR';break
        recovery=(old or {}).get('recovery',{})
        prior=recovery.get('prior_token_receipts',[])
        if status=='queued' and high_ok and (prior or recovery.get('existing_roi_tasks') or recovery.get('low_confidence_policy_tokens')):
            status='HOLD_HIGH_CORRELATED'
        if status=='queued' and high_ok:status='queued_high_rotation_bound'
        if status=='queued' and prior:status='REUSE_EXACT_HISTORICAL_REQUIRED' if len(ids)==1 else 'HOLD_PARTIAL_HISTORICAL'
        identity=dict(lot=lot,ref=page['page_ref'],source_digest=source['source_digest'],page_no=int(source['page_no']),layout_revision=geom['layout_revision'],
                      effective_sha256=sha,orientation_receipt=receipt['checksum'],rotation_ccw_resolved=0,bbox=raw,word_indices=ids)
        result.append(dict(task_id=fingerprint(identity),identity=identity,status=status,gap_sha256=fingerprint(gap),gap_id=gap['gap_id'],
                           printed_date=c.get('date'),direction=c.get('possible_direction'),prior_token_receipts=prior,
                           high_triage_sha256=fingerprint(high_matches[0]) if high_ok else None,
                           admission='HOLD_EXPLICIT_VISUAL_EU_REQUIRED',requires_explicit_direction=True))
    return seal(dict(schema='nursind.orientation_roi_plan.v1',counts=dict(Counter(t['status'] for t in result)),tasks=result))



def literal_proposal(task,readings):
    """Correlated local variants may reveal E/U, not prove or publish a punch."""
    valid=(isinstance(readings,list) and len(readings)==2 and {r.get('variant') for r in readings}=={'raw','contrast'}
           and all(isinstance(r.get('score'),(int,float)) and .85<=r['score']<=1 for r in readings))
    clocks=[ocr_recovery_policy.explicit_clock(r.get('text',''),exact=True) for r in readings] if valid else []
    observed=clocks[0] if len(clocks)==2 and clocks[0] is not None and clocks[0]==clocks[1] and clocks[0][3] else None
    suggestion=None
    if observed and task.get('direction') in (None,observed[0]) and task.get('printed_date'):
        suggestion=dict(date=task['printed_date'],time=f'{observed[1]:02}:{observed[2]:02}',direction=observed[0])
    return dict(raw_readings=readings,suggested_event=suggestion,proof_status='CORRELATED_OCR_ONLY',
                approval_required=True,admission='HOLD_EXPLICIT_VISUAL_EU_REQUIRED')
