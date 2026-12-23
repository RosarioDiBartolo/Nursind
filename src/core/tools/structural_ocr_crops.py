"""Crop plans, conservative OCR token union, and partial reference metrics."""
from collections import Counter
import re

STRATEGIES=('O0_full','O1_production_regional','O2_table','O3_row_groups','O4_rows','O5_columns_oracle','O6_cells_oracle','O7_direct_cells_oracle','O8_adaptive')
CLOCK=re.compile(r'(?<!\d)([01]?\d|2[0-4])[:,.]([0-5]\d)(?!\d)')
FULL=[0.,0.,1.,1.]


def area(b): return max(0,b[2]-b[0])*max(0,b[3]-b[1])
def overlap(a,b): return area([max(a[0],b[0]),max(a[1],b[1]),min(a[2],b[2]),min(a[3],b[3])])


def plan(strategy, geometry, gold):
    if strategy=='O1_production_regional':return [],'production_pipeline_rerenders_adaptive_dpi_and_preprocessing_not_identical_raster'
    if strategy in ('O0_full','O8_adaptive'):
        return [{'id':'full','bbox':FULL,'direct':False}], ('no_validated_cell_geometry_full_fallback' if strategy=='O8_adaptive' else None)
    oracle=strategy in ('O5_columns_oracle','O6_cells_oracle','O7_direct_cells_oracle')
    items=(gold.get('items',[]) if gold and gold.get('verification')=='verified' else []) if oracle else geometry
    kind=('column' if strategy=='O5_columns_oracle' else 'cell' if oracle else 'region' if strategy=='O2_table' else 'row')
    rows=sorted((r for r in items if r['kind']==kind),key=lambda r:(r['bbox'][1],r['bbox'][0],r['id']))
    if strategy=='O3_row_groups':
        grouped=[]
        for i in range(0,len(rows),6):
            boxes=[r['bbox'] for r in rows[i:i+6]]; grouped.append({'id':f'row-group-{i//6}','bbox':[min(b[0] for b in boxes),min(b[1] for b in boxes),max(b[2] for b in boxes),max(b[3] for b in boxes)]})
        rows=grouped
    return [{'id':r['id'],'bbox':r['bbox'],'direct':strategy=='O7_direct_cells_oracle'} for r in rows],None if rows else 'geometry_unavailable'


def pixel_box(box,w,h,pad=3):
    x0,y0,x1,y1=box;return [max(0,int(x0*w)-pad),max(0,int(y0*h)-pad),min(w,int(x1*w+.999)+pad),min(h,int(y1*h+.999)+pad)]


def global_token(text,confidence,box,crop,w,h, crop_id, direct=False):
    x0,y0,x1,y1=crop
    if direct: bounds=[x0/w,y0/h,x1/w,y1/h]
    else:
        bounds=[max(x0,min(x1,x0+min(p[0] for p in box)))/w,max(y0,min(y1,y0+min(p[1] for p in box)))/h,
                max(x0,min(x1,x0+max(p[0] for p in box)))/w,max(y0,min(y1,y0+max(p[1] for p in box)))/h]
    return {'text':str(text),'confidence':float(confidence),'bbox':[float(v) for v in bounds],'bbox_kind':'crop_only' if direct else 'detected','crops':[crop_id]}


def dedupe(tokens):
    result=[]
    for t in sorted(tokens,key=lambda t:-t['confidence']):
        same=next((x for x in result if x['text']==t['text'] and min(area(x['bbox']),area(t['bbox']))>0 and overlap(x['bbox'],t['bbox'])/min(area(x['bbox']),area(t['bbox']))>=.8),None)
        if same: same['crops']=sorted(set(same['crops']+t['crops']))
        else: result.append(dict(t,crops=list(t['crops'])))
    for i,a in enumerate(result):
        av={m.group() for m in CLOCK.finditer(a['text'])}
        if not av:continue
        for b in result[i+1:]:
            bv={m.group() for m in CLOCK.finditer(b['text'])}
            if bv and av!=bv and min(area(a['bbox']),area(b['bbox']))>0 and overlap(a['bbox'],b['bbox'])/min(area(a['bbox']),area(b['bbox']))>=.8:
                a['clock_conflict']=b['clock_conflict']=True
    return result


def clocks(tokens):
    return [{'time':f'{int(m[1]):02}:{m[2]}','bbox':t['bbox'],'bbox_kind':t['bbox_kind'],'token_index':i,'conflict':bool(t.get('clock_conflict'))}
            for i,t in enumerate(tokens) for m in CLOCK.finditer(t['text']) if int(m[1])<24 or m[2]=='00']


def score(tokens,sections):
    sections=sections or {}; values=[v for v in clocks(tokens) if not v['conflict']]; geometry={g['id']:g for g in sections.get('geometry',{}).get('items',[])}; result={}
    punches=sections.get('punches',{}); truth=punches.get('items',[]) if punches.get('verification')=='verified' else []
    if truth:
        common=Counter(p['time'] for p in truth)&Counter(c['time'] for c in values)
        anchored=[p for p in truth if p.get('cell_id') in geometry];used=set();matched=0
        for p in anchored:
            cell=geometry[p['cell_id']]['bbox'];idx=next((i for i,c in enumerate(values) if i not in used and c['time']==p['time'] and overlap(c['bbox'],cell)>0 and overlap(c['bbox'],cell)/max(area(c['bbox']),1e-10)>.5),None)
            if idx is not None:used.add(idx);matched+=1
        result['clock_value']={'matched':sum(common.values()),'gold':len(truth),'coverage':punches['coverage'],'precision':None,'note':'Multiset of textual clock values only, not dated/directed events.'}
        result['cell_clock']={'matched':matched,'gold':len(anchored),'precision':None,'note':'Clock in labelled physical cell; direct recognition bbox is crop extent.'}
    days=sections.get('days',{}); truth=days.get('items',[]) if days.get('verification')=='verified' else [];matched=0;eligible=0
    for d in truth:
        row=geometry.get(d.get('row_id'))
        if not row:continue
        eligible+=1;b=row['bbox'];left=[b[0],b[1],b[0]+.15*(b[2]-b[0]),b[3]]
        if any(overlap(t['bbox'],left)>0 and re.match(r'^\s*0?'+str(d['day'])+r'(?!\d)',t['text']) for t in tokens):matched+=1
    if eligible:result['day_reading']={'matched':matched,'gold':eligible,'precision':None,'note':'Textual day at left edge of labelled row, no inferred day.'}
    return result
