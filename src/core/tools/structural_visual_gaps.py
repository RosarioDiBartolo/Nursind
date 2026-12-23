"""Shadow visual-gap candidates on one hash-bound raster and token layout."""
import re
from collections import defaultdict
from core.tools.ocr_region_diagnostics import visible_unread_regions
from core.semantic.ocr_gaps import DEFAULT_CONFIDENCE_THRESHOLD

CLOCK=re.compile(r'^(?:[EU]\s*)?(?:[01]?\d|2[0-3])[:.]?[0-5]\d$|^(?:[EU]\s*)?24[:.]00$',re.I)
GAP_STATES={'NO_TOKEN','LOW_CONFIDENCE','EXPECTED_MISSING'}


def box_pixels(box,width,height):
    x0,y0,x1,y1=map(float,box)
    if not (0<=x0<x1<=1 and 0<=y0<y1<=1): raise ValueError('Invalid normalized box')
    return [x0*width,y0*height,x1*width,y1*height]


def center_inside(token,box):
    x0,y0,x1,y1=token['bbox'];a,b,c,d=box
    return a<=(x0+x1)/2<c and b<=(y0+y1)/2<d


def diagnose(image, regions, words, *, coordinate_verified, clock_cells=(), confidence_threshold=DEFAULT_CONFIDENCE_THRESHOLD):
    """No OCR call. `None` means unavailable OCR; [] means ran with no tokens.

    Clock fields are supplied only by independently proven schema, never by
    inferred column labels or a segmentation proposal. Results are provisional.
    """
    h,w=image.shape[:2]; clock_cells=set(clock_cells)
    results=[]
    if words is not None:
        for word in words: box_pixels(word['bbox'],w,h)
        pixel_words=[dict(zip(('x0','y0','x1','y1'),box_pixels(word['bbox'],w,h))) for word in words]
    for r in regions:
        box=r['bbox']; pixels=box_pixels(box,w,h)
        record=dict(id=r['id'],kind=r['kind'],bbox=box,status='NOT_RUN',cause_candidate=None,reason='missing_or_unverified_ocr_input')
        if not coordinate_verified or words is None: results.append(record); continue
        tokens=[t for t in words if center_inside(t,box)]
        visible=bool(visible_unread_regions(image,layout_size=(w,h),regions=[pixels],words=[],geometry_verified=True))
        unread=bool(visible_unread_regions(image,layout_size=(w,h),regions=[pixels],words=pixel_words,geometry_verified=True)) if not tokens and visible else False
        record.update(token_count=len(tokens),visible_text_evidence=visible)
        if not tokens:
            if unread: record.update(status='NO_TOKEN',cause_candidate='ocr',reason='ocr_region_visible_ink_without_tokens')
            elif visible: record.update(status='UNRESOLVED',reason='overlapping_token_geometry')
            else: record.update(status='EMPTY',cause_candidate='document_or_unreadable',reason='no_glyph_like_evidence_not_verified_blank')
        else:
            clock=r['id'] in clock_cells
            relevant=[t for t in tokens if clock or CLOCK.fullmatch(t.get('text','').strip())]
            low=any(isinstance(t.get('confidence'),(float,int)) and 0<=t['confidence']<confidence_threshold for t in relevant)
            if low: record.update(status='LOW_CONFIDENCE',cause_candidate='ocr',reason='low_confidence_date_or_clock')
            elif clock and visible and not any(CLOCK.fullmatch(t.get('text','').strip()) for t in tokens):
                record.update(status='EXPECTED_MISSING',cause_candidate='ocr_or_parser',reason='clock_shape_missing_in_verified_cell')
            else: record.update(status='PRESENT',reason='tokens_present_not_semantically_validated',cause_candidate='parser_only_if_independent_semantic_disagreement')
        results.append(record)
    return results


def missing_calendar_rows(day_rows, *, verified_period, pitch, tolerance=.22):
    """Known adjacent calendar rows only, same verified period and pitch.

    A proposed missing day is a structural gap, never an inferred punch.
    """
    if not verified_period or not isinstance(pitch,(int,float)) or pitch<=0: return []
    groups=defaultdict(list)
    for row in day_rows:
        if (row.get('period')==verified_period and row.get('verified') is True
                and type(row.get('day')) is int and 1<=row['day']<=31): groups[row.get('region_id')].append(row)
    out=[]
    for region_id,rows in groups.items():
        if not region_id: continue
        rows=sorted(rows,key=lambda r:r['bbox'][1])
        for a,b in zip(rows,rows[1:]):
            if b['day']-a['day']!=2: continue
            ay=(a['bbox'][1]+a['bbox'][3])/2;by=(b['bbox'][1]+b['bbox'][3])/2
            if abs((by-ay)-2*pitch)>2*pitch*tolerance: continue
            x0=max(a['bbox'][0],b['bbox'][0]);x1=min(a['bbox'][2],b['bbox'][2]); mid=(ay+by)/2
            if x1<=x0 or mid-pitch/2<0 or mid+pitch/2>1: continue
            out.append(dict(id=f'{region_id}-day-{a["day"]+1}',kind='row',bbox=[x0,mid-pitch/2,x1,mid+pitch/2],status='EXPECTED_MISSING',reason='verified_calendar_pitch_missing_row',cause_candidate='ocr_or_parser_or_document',day=a['day']+1,period=verified_period))
    return out


def missing_paired_columns(observed_ids, pairs):
    """Pair presence only with independently verified E/U schema and boxes."""
    result=[]
    for pair in pairs:
        if pair.get('verified') is not True or not pair.get('schema_reference'): continue
        members=pair.get('members',{})
        if set(members)!={'E','U'}: continue
        present=[role for role,info in members.items() if info.get('id') in observed_ids]
        if len(present)!=1: continue
        role=next(r for r in members if r not in present); info=members[role]
        try: box_pixels(info['bbox'],1,1)
        except (KeyError,ValueError,TypeError): continue
        result.append(dict(id=info['id'],kind='column',bbox=info['bbox'],status='EXPECTED_MISSING',reason='verified_paired_column_not_detected',cause_candidate='segmentation_or_document',expected_role=role))
    return result
