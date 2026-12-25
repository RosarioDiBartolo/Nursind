"""Conservative full-calendar row diagnostics over frozen canonical layout evidence."""
from calendar import monthrange
from dataclasses import asdict
from datetime import date
from statistics import median
import re

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import item_box, normalize_box
from core.semantic.models import Gap, SpatialAnchor, entity_id

VERSION = 'monthly-row-grid-v1'
MONTHS = 'gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre'.split()
WEEKDAYS = ('LU','MA','ME','GI','VE','SA','DO')
WEEKDAY_LONG = ('LUN','MAR','MER','GIO','VEN','SAB','DOM')
CLOCK = re.compile(r'([EU])\s*(\d{1,2})[:.](\d{2})', re.I)


def _bounds(boxes):
    return (min(b[0] for b in boxes),min(b[1] for b in boxes),max(b[2] for b in boxes),max(b[3] for b in boxes))


def _center(box):
    return ((box[0]+box[2])/2,(box[1]+box[3])/2)


def _context(page):
    view=page.get('integration_context') or {}; geom=page.get('geometry') or {}
    layout=view.get('spatial_context') or {}; source=view.get('page') or {}
    if (not geom.get('layout_revision') or not view.get('revision') or not source.get('source_digest')
        or source.get('source_mismatch') or geom.get('coordinate_space')!='upright_layout_normalized_top_left'
        or fingerprint(layout)!=geom.get('layout_revision')
        or any(layout.get(k)!=geom.get(k) for k in ('width','height'))
        or 'movement' in str(source.get('parser_id','')).lower()):
        return None
    words={}
    for w in layout.get('words',()):
        box=normalize_box(item_box(w),geom)
        if box and isinstance(w.get('word_index'),int):words[w['word_index']]=(dict(w, native_verified=page.get('diagnostics',{}).get('signals',{}).get('native_text') is True),box)
    return view,geom,source,words


def _word_ok(word,uncertain):
    return (word.get('word_index') not in uncertain and not word.get('ocr_conflict') and not word.get('movement_conflict')
            and ((isinstance(word.get('confidence'),(int,float)) and word['confidence']>=85)
                or (word.get('confidence') is None and word.get('native_verified'))))


def _header_month(period,words,uncertain):
    val=period['value']; year=val.get('year'); month=val.get('month')
    if type(year)!=int or not 1900<=year<=2100 or type(month)!=int or not 1<=month<=12:return None
    ids=period.get('anchor',{}).get('word_indices',())
    if not ids or any(i not in words or not _word_ok(words[i][0],uncertain) for i in ids):return None
    raw=' '.join(str(words[i][0].get('text','')) for i in ids).lower()
    if not re.search(r'\b'+MONTHS[month-1]+r'\s+'+str(year)+r'\b',raw):return None
    return year,month


def _explicit_date(tokens,day):
    texts=[str(t.get('text','')).strip().upper().rstrip('.,') for t in tokens]
    return (str(day.day) in texts or f'{day.day:02}' in texts) and any(v in texts for v in (WEEKDAYS[day.weekday()],WEEKDAY_LONG[day.weekday()]))


def detect_missing_rows(page):
    """Only interior holes in a strongly witnessed, near-complete month grid."""
    ctx=_context(page)
    if not ctx:return []
    view,geom,source,words=ctx; ref=page['page_ref']; rev=geom['layout_revision']
    entities=[e for e in page.get('entities',()) if not e.get('excluded')]
    uncertain={i for g in page.get('gaps',()) if g.get('type')=='ocr_quality' and g.get('status')=='OPEN' for i in g.get('anchor',{}).get('word_indices',())}
    periods=[e for e in entities if e['type']=='period']
    if len(periods)!=1 or periods[0].get('anchor',{}).get('layout_revision')!=rev:return []
    ym=_header_month(periods[0],words,uncertain)
    if not ym or view.get('period')!=f'{ym[0]:04}-{ym[1]:02}':return []
    last=monthrange(*ym)[1]
    tables=[e for e in entities if e['type']=='table' and e['value'].get('kind')=='inferred_punch_table']
    if len(tables)!=1:return []
    table=tables[0]; box=normalize_box(table['value'].get('bbox'),geom)
    if not box:return []
    columns=[e for e in entities if e['type']=='column' and e.get('parent_id')==table['id'] and e['value'].get('geometry')=='observed' and not e['value'].get('inferred_center')]
    if {e['value'].get('direction') for e in columns} != {'E','U'}:return []
    dates={}; rows={e['id']:e for e in entities if e['type']=='daily_row'}
    for e in (x for x in entities if x['type']=='date'):
        try: d=date.fromisoformat(e['value'].get('date',''))
        except (ValueError,TypeError):return []
        a=e.get('anchor',{}); ids=a.get('word_indices',())
        if ((d.year,d.month)!=ym or d.day in dates or e.get('parent_id') not in rows or e['value'].get('weekday_mismatch')
            or a.get('layout_revision')!=rev or not ids or any(i not in words or not _word_ok(words[i][0],uncertain) for i in ids)
            or not _explicit_date([words[i][0] for i in ids],d)):return []
        bounds=_bounds([words[i][1] for i in ids]); cx,cy=_center(bounds)
        if max(abs(_center(words[i][1])[1]-cy) for i in ids)>.004:return []
        dates[d.day]=(cx,cy,bounds,e['id'],list(ids))
    days=sorted(dates)
    if len(days)<max(3,(last*4+4)//5) or days[0]!=1 or days[-1]!=last:return []
    pitch=median((dates[b][1]-dates[a][1])/(b-a) for a,b in zip(days,days[1:])); x=median(dates[d][0] for d in days)
    if not .003<=pitch<=.05 or max(abs(dates[d][0]-x) for d in days)>.025:return []
    offset=median(dates[d][1]-pitch*d for d in days)
    if any(abs(dates[d][1]-(offset+pitch*d))>pitch*.20 for d in days):return []
    # The same punch-table band has to span the full calendar; no split weeks.
    if box[1]>dates[1][1] or box[3]<dates[last][1] or max(dates[d][2][2] for d in days)>=box[2]:return []
    x0=min(box[0],min(dates[d][2][0] for d in days)); date_right=max(dates[d][2][2] for d in days)+.01
    witnesses=[{'date':date(*ym,d).isoformat(),'entity_id':dates[d][3],'word_indices':dates[d][4]} for d in days]
    identity=fingerprint([VERSION,source['source_digest'],rev,view['revision'],witnesses,box, pitch])
    results=[]
    for d in sorted(set(range(1,last+1))-dates.keys()):
        y=offset+pitch*d; band=(x0,y-pitch*.42,box[2],y+pitch*.42)
        if not (0<=band[1]<band[3]<=1):continue
        # An already represented row with unresolved date is not a missing row.
        if any(a.get('layout_revision')==rev and a.get('boxes') and band[1]<=_center(_bounds(a['boxes']))[1]<=band[3]
               for a in (row.get('anchor',{}) for row in rows.values())):continue
        day=date(*ym,d); local=[(i,w,b) for i,(w,b) in words.items() if band[1]<=_center(b)[1]<=band[3] and x0-.01<=_center(b)[0]<=date_right]
        matched=_explicit_date([w for _,w,b in local if _word_ok(w,uncertain)],day)
        reason='parser_missing_daily_row' if matched else 'suspected_missing_daily_row'
        a=SpatialAnchor(rev,boxes=(band,),method='hypothesized_row_bbox')
        gap=asdict(Gap(entity_id(ref,'gap',[VERSION,day.isoformat(),rev,identity]),ref,'missing_daily_row',None,ref,reason,a,view['revision'],True))
        gap['row_evidence']={'expected_date':day.isoformat(),'bbox':band,'bbox_hypothesized':True,'source_digest':source['source_digest'],'layout_revision':rev,'witness_identity':identity,'witnesses':witnesses,'detector_version':VERSION,'date_band_right':date_right,'punch_band':(box[0],box[2])}
        results.append(gap)
    return results


def recover_candidate(page,gap):
    """Recover only an independently token-confirmed missing row, not empty/ambiguous bands."""
    fresh=next((g for g in detect_missing_rows(page) if g['gap_id']==gap.get('gap_id')),None)
    if not fresh or fingerprint(fresh['row_evidence'])!=fingerprint(gap.get('row_evidence')) or fresh['reason']!='parser_missing_daily_row':return None
    _,_,_,words=_context(page); evidence=fresh['row_evidence']; band=evidence['bbox']; day=date.fromisoformat(evidence['expected_date'])
    uncertain={i for g in page.get('gaps',()) if g.get('type')=='ocr_quality' and g.get('status')=='OPEN' for i in g.get('anchor',{}).get('word_indices',())}
    x0,x1=evidence['punch_band']; tokens=[(w,b) for w,b in words.values() if band[1]<=_center(b)[1]<=band[3] and x0<=_center(b)[0]<=x1]
    events=[]
    for w,b in sorted(tokens,key=lambda t:_center(t[1])[0]):
        t=str(w.get('text','')).strip()
        if t in ('-','--','---'):continue
        match=CLOCK.fullmatch(t)
        if not match or not _word_ok(w,uncertain) or not (band[1]<=b[1]<b[3]<=band[3] and x0<=b[0]<b[2]<=x1):return None
        direction=match[1].upper(); hour,minute=int(match[2]),int(match[3]); clock=f'{hour:02}:{minute:02}'
        if hour>24 or minute>59 or (hour==24 and minute):return None
        event={'time':clock,'direction':direction,'bbox':b,'word_indices':[w['word_index']]}
        if any((e['time'],e['direction'])==(clock,direction) for e in events):return None
        events.append(event)
    if not events:return None
    # Do not recreate an event already associated with that date by another strategy.
    for entity in page.get('entities',()):
        if entity['type']!='event' or entity.get('excluded'):continue
        anchor=entity.get('anchor',{})
        if str(entity['value'].get('event_ts','')).startswith(day.isoformat()):return None
        if anchor.get('layout_revision')==evidence['layout_revision'] and any(
            band[1]<=_center(b)[1]<=band[3] for b in anchor.get('boxes',())):return None
    return {'date':day.isoformat(),'events':events,'reason':'verified_frozen_ocr_date_weekday_and_explicit_punch_directions'}
