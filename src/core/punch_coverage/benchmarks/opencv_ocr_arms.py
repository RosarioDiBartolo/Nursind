"""Recognition-only actual batching, selective detector fallback and bounded recovery."""
from collections import Counter
import math
from time import perf_counter
import cv2
import numpy as np
from core.documents.rapid_ocr import make_engine, readings
from core.punch_coverage.missing_token_geometry import segment
from core.punch_coverage.benchmarks.opencv_ocr_geometry import (
    area,bbox,box_polygon,coverage,expand,detect,
)

MIN_CONF=.30
GOOD_CONF=.75
D_BUDGET=16
E_BUDGET=10


def local_engine():
    """Exact production model settings, no external service; lazy load on CPU."""
    return make_engine(False,1,1)


def recognition(engine,image,boxes,*,grouped):
    """Use RapidOCR's actual recognizer list-input API and count tensor batches."""
    from rapidocr.ch_ppocr_rec import TextRecInput
    h,w=image.shape[:2]
    items=[];crops=[]
    for b in boxes:
        pad=max(2,round((b[3]-b[1])*.16))
        c=expand(b,pad,w,h)
        crops.append(np.ascontiguousarray(image[c[1]:c[3],c[0]:c[2]]))
    if not crops:return [],dict(seconds=0,calls=0,batches=0,batch_sizes={},tensor_shapes={},crop_area=0)
    rec=engine._load_rec_model()
    original=rec.session.infer_argmax
    sizes=Counter();shapes=Counter();inference=0.
    def traced(batch):
        nonlocal inference
        sizes[int(batch.shape[0])]+=1
        shapes['x'.join(str(n) for n in batch.shape)]+=1
        t=perf_counter()
        try:return original(batch)
        finally:inference+=perf_counter()-t
    rec.session.infer_argmax=traced
    started=perf_counter()
    calls=0
    try:
        # Individual calls are B. C passes the entire crop list, and the actual
        # recognizer batches by aspect ratio in ONNX tensors of up to rec_batch_num.
        groups=[crops] if grouped else [[crop] for crop in crops]
        for group in groups:
            result=rec(TextRecInput(img=group,return_word_box=False));calls+=1
            if len(result.txts or ())!=len(group) or len(result.scores)!=len(group):
                raise ValueError('recognition_count_mismatch')
            items.extend(zip(result.txts,result.scores))
    finally:rec.session.infer_argmax=original
    observations=[dict(box=b,text=str(t).strip(),confidence=float(s))
                  for b,(t,s) in zip(boxes,items,strict=True)]
    return observations,dict(seconds=perf_counter()-started,calls=calls,
        batches=sum(sizes.values()),batch_sizes=dict(sizes),tensor_shapes=dict(shapes),
        inference_seconds=inference,crop_area=sum(c.shape[0]*c.shape[1] for c in crops))


def as_items(observations):
    return [(x['text'],box_polygon(x['box']),x['confidence']) for x in observations
            if x['text'] and x['confidence']>=MIN_CONF]


def whole_detector(engine,image):
    started=perf_counter()
    result=engine(image)
    return readings(result),dict(seconds=perf_counter()-started,
            engine_stages_seconds=dict(zip(('detector','classifier','recognizer'),result.elapse_list or [])),
            calls=1,area=int(image.shape[0]*image.shape[1]))


def select_uncertain(observations,w,h,budget=D_BUDGET):
    """Choose image regions only from low/empty recognition; no gold or inferred text."""
    uncertain=sorted((r for r in observations if not r['text'] or r['confidence']<GOOD_CONF),
                     key=lambda r:(bool(r['text']),r['confidence'],r['box'][1],r['box'][0]))
    regions=[]
    for r in uncertain:
        b=r['box']; pad=max(8,round((b[3]-b[1])*.6));c=expand(b,pad,w,h)
        if any(coverage(c,o)>.8 for o in regions):continue
        regions.append(c)
        if len(regions)==budget:break
    return regions,len(uncertain)


def merge_observations(seed,proposed):
    """Preserve all known-good text; replace tentative overlap only with stronger evidence."""
    items=[dict(r) for r in seed]
    accepted=0
    for new in proposed:
        b=new['box']
        if not new['text'] or new['confidence']<GOOD_CONF:continue
        hits=[r for r in items if max(coverage(b,r['box']),coverage(r['box'],b))>=.5]
        if any(r['confidence']>=GOOD_CONF and r['text'] for r in hits):continue
        if any(r['confidence']>=new['confidence'] and r['text'] for r in hits):continue
        # Don't invent text by combining disparate boxes; actual local OCR only.
        items=[r for r in items if r not in hits]
        items.append(new);accepted+=1
    return items,accepted


def fallback(engine,image,observations,regions):
    proposed=[];metrics=dict(seconds=0.,calls=0,area=0,detector_seconds=0.,recognizer_seconds=0.)
    for box in regions:
        x0,y0,x1,y1=box
        items,m=whole_detector(engine,np.ascontiguousarray(image[y0:y1,x0:x1]))
        metrics['seconds']+=m['seconds'];metrics['calls']+=1;metrics['area']+=m['area']
        for field in ('detector','recognizer'):
            value=m['engine_stages_seconds'].get(field)
            if value is not None:metrics[field+'_seconds']+=float(value)
        for text,polygon,conf in items:
            b=bbox([[x+x0,y+y0] for x,y in polygon])
            proposed.append(dict(box=b,text=text,confidence=float(conf)))
    merged,accepted=merge_observations(observations,proposed)
    metrics.update(proposed=len(proposed),accepted=accepted)
    return merged,metrics


def adaptive_regions(gray,dpi,observations,used,budget=E_BUDGET):
    """Independent glyph-run proposals without a substantial explained overlap."""
    started=perf_counter()
    runs,status,limits=segment(gray,dpi)
    h,w=gray.shape
    # Compare against every available confident text region; never treat
    # geometric box count as recognized or parsed attendance.
    recognized=[r['box'] for r in observations if r['text'] and r['confidence']>=GOOD_CONF]
    proposals=[]
    for run in runs:
        b=list(run.box)
        if any(coverage(b,t)>=.5 and coverage(t,b)>=.5 for t in recognized):continue
        crop=expand(b,max(8,round(run.height*.5)),w,h)
        if any(coverage(crop,t)>=.5 for t in used):continue
        proposals.append(crop)
    proposals.sort(key=lambda b:(area(b),b[1],b[0]))
    regions=[]
    for b in proposals:
        if any(coverage(b,t)>=.5 for t in regions):continue
        regions.append(b)
        if len(regions)>=budget:break
    return regions,dict(seconds=perf_counter()-started,unexplained_regions=len(proposals),
                        raster_status=status,limits=limits)

def missing_date_regions(layout,gray,origin,used,budget=4):
    """Bounded day-lane crop from printed row fit, never synthesize its contents."""
    from core.documents.ocr_structure import day_band
    from core.parsing import parse_day_header
    band=day_band(layout)
    if band is None:return []
    present={p[0] for line in layout['lines'] if (p:=parse_day_header(line['text']))}
    h,w=gray.shape
    sx,sy=w/layout['width'],h/layout['height']
    result=[]
    for day in range(band.first_day+1,band.last_day):
        if day in present:continue
        y=band.first_y+(day-band.first_day)*band.step
        b=[max(0,int((band.left-origin[0]-band.step*.4)*sx)),
           max(0,int((y-origin[1]-band.step*.45)*sy)),
           min(w,int((band.right-origin[0]+band.step*.4)*sx)),
           min(h,int((y-origin[1]+band.step*.45)*sy))]
        if b[2]<=b[0] or b[3]<=b[1] or any(coverage(b,u)>=.5 for u in used):continue
        crop=gray[b[1]:b[3],b[0]:b[2]]
        if np.count_nonzero(crop<180)<max(5,crop.size*.01):continue
        result.append(b)
        if len(result)>=budget:break
    return result
