"""Source-bound rendering, original A receipt and full-document parser adapters."""
from copy import deepcopy
from time import perf_counter
import pdfplumber
import numpy as np
from core.documents.ocr_image import deskew,restore_boxes
from core.documents.rapid_ocr import layout_from_readings
from core.documents.ocr_structure import evidence
from core.punch_coverage.benchmarks.cached_ocr_comparison import (
    validate_layout_receipt,substitute_bound_model,
)
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import read
from core.punch_coverage.benchmarks.full_ocr_pilot_trial import (
    load_bound,event_list,
)
from core.workspace.global_parser_replay import need,parse_frozen,unpack
from core.workspace.projection import build_document
from core.pipeline.fingerprints import fingerprint,file_digest
from core.parsing import parse_day_header
from core.punch_coverage.benchmarks.opencv_ocr_geometry import source_box


def bind_a(pilot,cached,plan,row):
    sid=row['sample_id']
    layout=read(pilot/'layouts'/(sid+'.json'))
    hold=read(pilot/'receipts'/(sid+'.json'))
    validate_layout_receipt(plan,row,layout,hold)
    comparison=read(cached/'receipts'/(sid+'.json'))
    need(comparison['status']=='COMPLETE' and comparison['original_plan_id']==plan['id']
         and comparison['original_ocr_receipt']==layout['id']
         and comparison['original_hold_receipt']==hold['id']
         and comparison['sample_id']==sid and comparison['layout_revision']==row['layout_revision']
         and comparison['source_digest']==row['source_digest'] and comparison['page_no']==row['page_no']
         and comparison['pair']['fresh_layout_sha']==fingerprint(layout['layout']),
         'original_a_comparison_mismatch')
    return layout,comparison


def render(snapshot,row,plan,a):
    """Reuse exact *known* A orientation; compare detection conditionally, not orientation."""
    profile=next(iter(a['profile'].values()))
    opt=plan['producer']['settings'][row['lot']]['options']
    dpi,angle=profile['render_dpi'],profile['selected_orientation_ccw']
    need(angle in (0,90,180,270) and a['layout'].get('rotation_ccw',0)==angle,'a_rotation_unbound')
    started=perf_counter()
    with pdfplumber.open(snapshot['source']) as pdf:
        need(len(pdf.pages)==len(snapshot['original']['pages']),'pdf_page_count_mismatch')
        page=pdf.pages[row['page_no']-1]; expected=opt['dpi']
        import math
        while math.ceil(page.width*expected/72)*math.ceil(page.height*expected/72)>opt['max_pixels']:expected-=1
        need(dpi==expected,'dpi_mismatch')
        origin=(float(page.bbox[0]),float(page.bbox[1]))
        width,height=(page.height,page.width) if angle in (90,270) else (page.width,page.height)
        need(abs(width-a['layout']['width'])<.01 and abs(height-a['layout']['height'])<.01,
             'a_frame_dimension_mismatch')
        with page.to_image(resolution=dpi,force_mediabox=True,antialias=True).original as raw:
            rotated=raw.rotate(angle,expand=True) if angle else raw
            prepared,inverse,skew=deskew(rotated) if opt['deskew'] else (rotated,None,0)
            try:
                need(abs(skew-profile.get('deskew_degrees',0))<.001,'deskew_mismatch')
                # A may have used a selected denoise pass. Matching this input
                # is necessary before comparing detection on the same raster.
                if a['layout'].get('ocr_preprocessed'):
                    from core.documents.ocr_image import clean_raster
                    with clean_raster(prepared) as img:
                        image=np.asarray(img.convert('RGB'))[:,:,::-1].copy()
                else:image=np.asarray(prepared.convert('RGB'))[:,:,::-1].copy()
            finally:
                if prepared is not rotated:prepared.close()
                if rotated is not raw:rotated.close()
    need(file_digest(snapshot['source'])==row['source_digest'],'pdf_changed_during_render')
    return image,dict(dpi=dpi,angle=angle,width=width,height=height,origin=origin,
                      skew=skew,inverse=inverse,seconds=perf_counter()-started,
                      raster_shape=list(image.shape))


def to_layout(items,row,frame,detector,*,restore=True):
    h,w=frame['raster_shape'][:2]
    result=layout_from_readings(items,page_no=row['page_no'],width=frame['width'],
        height=frame['height'],image_size=(w,h),origin=frame['origin'])
    result['ocr_detector']=detector
    if frame['angle']:result['rotation_ccw']=frame['angle']
    if frame['skew']:
        result['ocr_deskew_degrees']=frame['skew']
        if restore:restore_boxes(result,(w,h),frame['inverse'],frame['origin'])
    return result


def normalized_words(layout,frame):
    """Word observations in PDF's rendered source frame, no inferred event boxes."""
    ox,oy=frame['origin'];w,h=frame['width'],frame['height']
    result=[]
    for word in layout['words']:
        b=[max(0,min(w,word['x0']-ox)),max(0,min(h,word['y0']-oy)),
           max(0,min(w,word['x1']-ox)),max(0,min(h,word['y1']-oy))]
        if b[2]<=b[0] or b[3]<=b[1]:continue
        result.append(dict(bbox=source_box(b,w,h,frame['angle']),confidence=word.get('confidence')))
    return result


def structural(layout):
    return dict(observed_day_numbers=sorted({d[0] for line in layout['lines']
                if (d:=parse_day_header(line['text']))}),
                metrics=evidence(layout),words=len(layout['words']))


def parse_arm(snapshot,row,layout,run):
    """Replay current parser on full document and compose with same immutable sources."""
    old=snapshot['payload']; original=snapshot['original']
    old_text='\n'.join(l['text'] for p in old['layout']['pages']
        if p['page_no']==row['page_no'] for l in p['lines'])
    reframe=len(old['layout']['pages'])>1 and (
        not old_text or old['document']['full_text'].count(old_text)!=1)
    if reframe:
        old=deepcopy(old)
        old['document']['full_text']='\n'.join(l['text'] for p in old['layout']['pages'] for l in p['lines'])
    fresh=substitute_bound_model(old,layout,row['page_no'])
    doc,input_sha=parse_frozen(snapshot['root'],row['doc_key'],original,fresh,run)
    parsed,=[p for p in doc['pages'] if p['page_ref']==row['ref']]
    info=dict(snapshot['manifest'],document_hashes={row['doc_key']:fingerprint(doc)})
    projection=build_document(row['lot'],doc,info,snapshot['sources'])
    details={r[1]:unpack(r[2]) for r in projection['details']}
    effective=details[row['ref']]['page']
    protected={e['id']:e for e in event_list(snapshot['old_effective']['page']) if e['origin'] in ('ai','manual')}
    items=event_list(effective);em={e['id']:e for e in items}
    return dict(raw=event_list(parsed),effective=items,coverage=details[row['ref']]['coverage'],
        protected_missing=sorted(protected.keys()-em.keys()),
        protected_changed=sorted(i for i in protected.keys()&em.keys() if protected[i]!=em[i]),
        state=parsed['quality'].get('functional_state'),effective_state=effective['quality'].get('functional_state'),
        input_sha=input_sha,full_text_reframed_both_arms=reframe)
