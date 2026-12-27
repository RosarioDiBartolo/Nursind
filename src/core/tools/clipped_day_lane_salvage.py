"""Proposal-only recovery for monthly day numerals with unreadable weekday/header.

This isolated helper never calls OCR, never alters parser or canonical pages. It
requires literal date and direction evidence plus an independently fitted day
lane, and leaves unmarked clocks/markers unresolved.
"""
from calendar import monthrange
from collections import Counter
from datetime import date
import math
import re
from statistics import median

MONTHS={m:i for i,m in enumerate('gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre'.split(),1)}
PERIOD=re.compile(r'\b('+'|'.join(MONTHS)+r')\s+((?:19|20)\d{2})\b',re.I)
CLOCK=re.compile(r'([EU])((?:[01]\d|2[0-3]))[:.]?([0-5]\d)[.,]?',re.I)
DAY=re.compile(r'\d{2}')


def _valid_box(w,width,height):
    try:
        x0,y0,x1,y1=(float(w[k]) for k in ('x0','y0','x1','y1'))
    except (ValueError,TypeError,KeyError):return None
    if not all(math.isfinite(x) for x in (x0,y0,x1,y1)) or not (0<=x0<x1<=width and 0<=y0<y1<=height):return None
    return x0,y0,x1,y1


def _center(b):return ((b[0]+b[2])/2,(b[1]+b[3])/2)


def _baseline(a,b):
    h=min(a[3]-a[1],b[3]-b[1]);return min(a[3],b[3])-max(a[1],b[1])>=.55*h


def propose(layout):
    """Return exact OCR anchor proposals; no claims of complete page coverage."""
    width,height=float(layout['width']),float(layout['height'])
    if width<=0 or height<=0:return None
    lines=layout['lines'];words=layout['words']; candidates=[]
    periods={(int(m[2]),MONTHS[m[1].lower()]) for line in lines[:12] for m in PERIOD.finditer(line.get('text','')) if float(line.get('y0',height))<.2*height}
    if len(periods)!=1:return None
    year,month=next(iter(periods)); last=monthrange(year,month)[1]
    # Positive, nearby attendance context despite damaged date/punch labels.
    head=' '.join(line.get('text','').lower() for line in lines[:8] if float(line.get('y0',height))<.16*height)
    if not (re.search(r'\bpresenz[ae]\b',head) and re.search(r'\bassenz[ae]\b',head)):return None
    for i,line in enumerate(lines):
        members=[]
        for wi in line.get('word_indices',[]):
            if not isinstance(wi,int) or not 0<=wi<len(words):return None
            b=_valid_box(words[wi],width,height)
            if b:members.append((wi,str(words[wi]['text']).strip(),b))
        members.sort(key=lambda t:t[2][0]);
        if not members:continue
        for wi,raw,b in members[:2]:
            x,y=_center(b)
            if DAY.fullmatch(raw) and 1<=int(raw)<=last and .015*width<=x<=.14*width and .05*height<=y<=.9*height:
                candidates.append((i,wi,int(raw),x,y,b,members))
    if len(candidates)<max(12,int(.7*last)):return None
    h=median(c[5][3]-c[5][1] for c in candidates);best={};bestscore=(-1,0)
    for a in candidates:
        for b in candidates:
            if b[2]-a[2]<6 or b[4]<=a[4] or abs(b[3]-a[3])>.65*h:continue
            pitch=(b[4]-a[4])/(b[2]-a[2])
            if not .65*h<=pitch<=2.8*h:continue
            fit=[c for c in candidates if abs(c[3]-a[3])<=.65*h and abs(c[4]-a[4]-(c[2]-a[2])*pitch)<=.32*pitch]
            if len({c[2] for c in fit})!=len(fit) or len({c[0] for c in fit})!=len(fit):continue
            score=(len(fit),-sum(abs(c[4]-a[4]-(c[2]-a[2])*pitch) for c in fit))
            if score>bestscore:bestscore=score;best={c[2]:c for c in fit}
    if len(best)<max(12,int(.7*last)) or min(best)>3 or max(best)<last-2:return None
    # A rejected day at the same x lane may be a conflicting OCR date; do not
    # silently choose from competing labels. A split or absent day is permitted,
    # but no event is ever emitted for that day.
    lane_x=median(c[3] for c in best.values()); accepted_ids={c[1] for c in best.values()}
    if any(abs(c[3]-lane_x)<=.65*h and c[1] not in accepted_ids for c in candidates):return None
    anchored=[];bare=[]
    for day,c in sorted(best.items()):
        i,wi,_,x,y,daybox,members=c
        for k,raw,box in members:
            px,py=_center(box)
            if not daybox[2]<box[0] or px>lane_x+.38*width or not _baseline(daybox,box):continue
            m=CLOCK.fullmatch(raw)
            if not m or (m[2]=='00' and m[3]=='00'):
                if re.fullmatch(r'(?:[01]\d|2[0-3])[:.][0-5]\d[.,]?',raw):bare.append((day,k))
                continue
            anchored.append(dict(date=date(year,month,day).isoformat(),time=f'{m[2]}:{m[3]}',direction=m[1].upper(),day_word=wi,day_raw=str(words[wi]['text']),clock_word=k,clock_raw=raw,line_index=i,bbox=[box[0]/width,box[1]/height,box[2]/width,box[3]/height],x=px,physical_day_bbox=[daybox[0]/width,daybox[1]/height,daybox[2]/width,daybox[3]/height]))
    # At least three independently explicit paired rows establish attendance,
    # not an accounting table. Each candidate column has >=3 distinct observed
    # same-direction days; column geometry never supplies a missing direction.
    directions={c[2]:{a['direction'] for a in anchored if a['date']==date(year,month,c[2]).isoformat()} for c in best.values()}
    if sum(v=={'E','U'} for v in directions.values())<3:return None
    supported=[]
    for a in anchored:
        peers={b['date'] for b in anchored if b['direction']==a['direction'] and abs(b['x']-a['x'])<=h}
        if len(peers)>=3:
            supported.append({k:v for k,v in a.items() if k!='x'})
    if not supported:return None
    return dict(period=[year,month],day_cells=len(best),explicit_candidates=supported,unmarked_clock_anchors=[{'day':d,'word':w} for d,w in bare],scope='PROPOSAL_ONLY_PRINTED_DAY_PERIOD_EXPLICIT_DIRECTION',coverage_complete_claimed=False)
