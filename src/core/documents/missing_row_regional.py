"""Bounded local OCR of a hypothesized daily row; evidence only, never publication."""
from datetime import date
from hashlib import sha256
from math import ceil, floor, isfinite
from time import monotonic

from core.documents.ocr_options import OcrOptions
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import normalize_box, item_box
from core.workspace.missing_row_detection import (detect_missing_rows, WEEKDAYS, WEEKDAY_LONG, CLOCK)

DPI = 300
MAX_PAGE_PIXELS = 25_000_000
MAX_CROP_PIXELS = 2_000_000
MIN_CONFIDENCE = 90


def _render(pdf, page_no, geom, box):
    import pymupdf
    from PIL import Image
    with pymupdf.open(pdf) as doc:
        if doc.is_repaired or doc.needs_pass or not 1<=page_no<=doc.page_count:
            raise ValueError('invalid_pdf_or_page')
        page=doc[page_no-1]; angle=geom.get('rotation_ccw') or 0
        if angle not in (0,90,180,270):raise ValueError('unsupported_rotation')
        w,h=page.rect.width,page.rect.height
        expected=(h,w) if angle in (90,270) else (w,h)
        if not all(abs(v/g-1)<=.015 for v,g in zip(expected,(geom['width'],geom['height']))):raise ValueError('incompatible_geometry')
        zoom=DPI/72
        if ceil(w*zoom)*ceil(h*zoom)>MAX_PAGE_PIXELS:raise ValueError('oversized_page')
        pix=page.get_pixmap(matrix=pymupdf.Matrix(zoom,zoom),alpha=False)
        with Image.frombytes('RGB',(pix.width,pix.height),pix.samples) as raw:
            with raw.rotate(angle,expand=True) if angle else raw.copy() as upright:
                width,height=upright.size;x0,y0,x1,y1=box
                pixels=(floor(x0*width),floor(y0*height),ceil(x1*width),ceil(y1*height))
                if (pixels[2]-pixels[0])*(pixels[3]-pixels[1])>MAX_CROP_PIXELS:raise ValueError('oversized_crop')
                rendered=(pixels[0]/width,pixels[1]/height,pixels[2]/width,pixels[3]/height)
                return upright.crop(pixels),rendered


def _read(raster,timeout):
    from core.documents.offline_sources import require_local_models
    from core.documents.rapid_ocr import recognize
    require_local_models()
    opts=OcrOptions(enabled=True,fallback=False,threads=1,timeout_seconds=timeout,auto_orient=False,deskew=False,preprocess=False,region_ocr=False)
    width,height=raster.size
    return recognize(raster,opts,page_no=1,width=width,height=height,origin=(0,0))


def _tokens(layout,rendered,box,raster):
    width,height=raster.size; x0,y0,x1,y1=rendered; tokens=[]
    for w in layout.get('words',()):
        b=normalize_box(item_box(w),{'width':width,'height':height}); conf=w.get('confidence')
        if b is None or not isinstance(conf,(int,float)) or not isfinite(conf) or not 0<=conf<=100:
            raise ValueError('invalid_reading')
        global_box=(x0+b[0]*(x1-x0),y0+b[1]*(y1-y0),x0+b[2]*(x1-x0),y0+b[3]*(y1-y0))
        if not (box[0]<=global_box[0]<global_box[2]<=box[2] and box[1]<=global_box[1]<global_box[3]<=box[3]):
            raise ValueError('reading_crosses_candidate_boundary')
        tokens.append(dict(raw=w['text'],bbox=global_box,confidence=conf))
    return tokens


def _proposal(tokens,evidence):
    day=date.fromisoformat(evidence['expected_date']); date_tokens=[]; events=[]; x0,x1=evidence['punch_band']
    for token in sorted(tokens,key=lambda t:t['bbox'][0]):
        t=token['raw'].strip().upper();b=token['bbox'];c=token['confidence']
        if c<MIN_CONFIDENCE:return None
        if b[2]<=evidence['date_band_right']:
            date_tokens.extend(t.split());continue
        if not x0<=b[0]<b[2]<=x1:return None
        if t in ('-','--','---'):continue
        m=CLOCK.fullmatch(t)
        if not m:return None
        h,minute=int(m[2]),int(m[3]); clock=f'{h:02}:{minute:02}'
        if h>24 or minute>59 or h==24 and minute:return None
        item=dict(time=clock,direction=m[1].upper(),bbox=b,confidence=c,raw=token['raw'])
        if any((e['time'],e['direction'])==(clock,item['direction']) for e in events):return None
        events.append(item)
    if len(date_tokens)!=2 or date_tokens[0] not in (str(day.day),f'{day.day:02}') or date_tokens[1] not in (WEEKDAYS[day.weekday()],WEEKDAY_LONG[day.weekday()]) or not events:return None
    if any(max(a['bbox'][0],b['bbox'][0])<min(a['bbox'][2],b['bbox'][2]) for i,a in enumerate(events) for b in events[i+1:]):return None
    return dict(date=day.isoformat(),events=events,reason='regional_ocr_explicit_date_weekday_and_direction',requires_review=True)


def regional_proposal(page,gap,store,*,timeout=30,read=_read):
    """Return traceable crop/readings/proposal; never modifies PDF, layout, or DB."""
    if not 1<=timeout<=60:raise ValueError('timeout must be in [1,60]')
    matching=next((g for g in detect_missing_rows(page) if g['gap_id']==gap.get('gap_id')),None)
    if not matching or fingerprint(matching['row_evidence'])!=fingerprint(gap.get('row_evidence')):raise ValueError('stale_candidate')
    e=matching['row_evidence'];ctx=page['integration_context'];geom=page['geometry']; page_no=ctx['page'].get('page_no')
    if type(page_no)!=int or page_no<1:raise ValueError('missing_source_page_number')
    if not isinstance(store,PDFSources):raise TypeError('verified PDFSources required')
    identity=dict(page_ref=page['page_ref'],gap_id=gap['gap_id'],source_digest=e['source_digest'],layout_revision=e['layout_revision'],witness_identity=e['witness_identity'],candidate_digest=fingerprint(matching),page_no=page_no,bbox=e['bbox'],rotation_ccw=geom.get('rotation_ccw') or 0,dpi=DPI)
    result=dict(identity=identity,status='unresolved',proposal=None,readings=[])
    start=monotonic();pdf=store.resolve(e['source_digest'])
    if pdf is None:return dict(result,status='source_missing_or_invalid')
    with _image_context(pdf,page_no,geom,e['bbox']) as (raster,rendered):
        result['raster']=dict(sha256=sha256(raster.tobytes()).hexdigest(),size=raster.size,mode=raster.mode,rendered_bbox=rendered)
        layout=read(raster,timeout);result['ocr_engine']=layout.get('ocr_engine','unknown');result['readings']=_tokens(layout,rendered,e['bbox'],raster)
    # Refuse a source changed during inference; output is bound to the exact PDF bytes.
    if store.resolve(e['source_digest'])!=pdf:raise ValueError('source_changed')
    result['proposal']=_proposal(result['readings'],e)
    result['status']='proposal_requires_review' if result['proposal'] else 'unresolved'
    result['elapsed_seconds']=round(monotonic()-start,3);return result


from contextlib import contextmanager

@contextmanager
def _image_context(pdf,page_no,geom,box):
    raster,rendered=_render(pdf,page_no,geom,box)
    with raster:yield raster,rendered
