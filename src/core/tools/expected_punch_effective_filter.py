"""Read-only post-composition shadow coverage assessment.

Physical occurrence identity, not the value tuple, determines deduplication.
This module returns a diagnostic disposition only, never closes or emits a gap.
"""
from collections import defaultdict
from datetime import date
from math import isclose, isfinite

from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status


def _box(value, width=1.,height=1.):
    if not isinstance(value,(list,tuple)) or len(value)!=4:return None
    try:a,b,c,d=map(float,value)
    except (ValueError,TypeError):return None
    if all(isfinite(x) for x in (a,b,c,d)) and 0<=a<c<=width and 0<=b<d<=height:
        return (a/width,b/height,c/width,d/height)
    return None


def _union(boxes):
    return tuple(fn(x[n] for x in boxes) for n,fn in enumerate((min,min,max,max)))


def _same(a,b):
    return bool(a and b and all(isclose(x,y,rel_tol=0,abs_tol=1e-6) for x,y in zip(a,b)))


def _overlap(a,b):
    return min(a[2],b[2])>max(a[0],b[0]) and min(a[3],b[3])>max(a[1],b[1])


class Coverage:
    """One indexed reader per frozen Effective page; O(words+entities+gaps)."""
    def __init__(self,layout,page,source_digest,layout_revision):
        self.layout=layout;self.page=page;self.rev=layout_revision
        self.w=layout.get('width');self.h=layout.get('height')
        geom=page.get('geometry',{});context=page.get('integration_context',{})
        self.bound=bool(isinstance(self.w,(int,float)) and isinstance(self.h,(int,float)) and self.w>0 and self.h>0
            and fingerprint(layout)==layout_revision==geom.get('layout_revision') and geom.get('width')==self.w and geom.get('height')==self.h
            and fingerprint(context.get('spatial_context'))==layout_revision and context.get('page',{}).get('source_digest')==source_digest
            and not context.get('page',{}).get('source_mismatch'))
        self.words={w.get('word_index'):w for w in layout.get('words',[])}
        self.bound=self.bound and isinstance(source_digest,str) and len(source_digest)==64 and len(self.words)==len(layout.get('words',[]))
        self.rows=defaultdict(list);self.dates=defaultdict(list);self.events=defaultdict(list);self.events_by_word=defaultdict(list);self.events_by_line=defaultdict(list);self.by_value=defaultdict(list);self.gaps=defaultdict(list)
        if not self.bound:return
        for e in page.get('entities',[]):
            if e.get('excluded'):continue
            if e['type']=='daily_row':
                for line in (e.get('anchor') or {}).get('line_ids',[]):self.rows[line].append(e)
            elif e['type']=='date':self.dates[e.get('parent_id')].append(e)
            elif e['type']=='event':
                anchor=e.get('anchor') or {}
                try:attrs=event_attributes(e);ready=event_pairing_status(e)=='READY'
                except (ValueError,TypeError,KeyError):attrs={};ready=False
                event=(e,anchor,attrs,ready)
                self.events[e.get('parent_id')].append(event)
                if anchor.get('layout_revision')==self.rev:
                    for idx in anchor.get('word_indices',[]):self.events_by_word[idx].append(event)
                    for line in anchor.get('line_ids',[]):self.events_by_line[line].append(event)
                if ready:self.by_value[(attrs['date'],attrs['time'],attrs['direction'])].append(event)
        for g in page.get('gaps',[]):
            if g.get('status') not in ('OPEN','CONFLICTING'):continue
            an=g.get('anchor') or {}
            if an.get('layout_revision')!=self.rev:continue
            for line in an.get('line_ids',[]):self.gaps[line].append(g)

    def word_box(self,idx):
        word=self.words.get(idx,{})
        return _box([word.get(k) for k in ('x0','y0','x1','y1')],self.w,self.h)

    def classify(self,candidate):
        result=dict(disposition='HOLD_UNBOUND_LAYOUT',priority='HOLD',covered=False,event_ids=[],possible_value_ids=[],existing_gap_ids=[])
        if not self.bound:return result
        ids=candidate.get('word_indices') or [];line=candidate.get('line_id');day=candidate.get('date')
        if not ids or len(ids)!=len(set(ids)) or any(self.words.get(i,{}).get('line_id')!=line for i in ids):return result
        boxes=[self.word_box(i) for i in ids]
        target=_box(candidate.get('bbox'),self.w,self.h)
        if not all(boxes) or not _same(target,_union(boxes)):return result
        # The candidate's day must be bound to the exact daily-row entity, not
        # inferred merely from a matching page period or repeated punch value.
        rows=[r for r in self.rows.get(line,[]) if (r.get('anchor') or {}).get('layout_revision')==self.rev and set(ids)<=set(r['anchor'].get('word_indices',[]))]
        if len(rows)!=1:return dict(result,disposition='HOLD_UNBOUND_ROW')
        row=rows[0];dates=self.dates[row['id']]
        if len(dates)!=1 or dates[0].get('value',{}).get('date')!=day or dates[0].get('value',{}).get('weekday_mismatch'):
            return dict(result,disposition='HOLD_UNCERTAIN_DATE')
        try:date.fromisoformat(day)
        except (ValueError,TypeError):return dict(result,disposition='HOLD_UNCERTAIN_DATE')
        candidate_set=set(ids);hint_dir=candidate.get('possible_direction');hints=set(candidate.get('possible_clock_cores') or [])
        exact=[];overlapping=[];foreign=[]
        for e,anchor,attrs,ready in self.events[row['id']]:
            if anchor.get('layout_revision')!=self.rev:continue
            indices=set(anchor.get('word_indices') or []);abox=[_box(x) for x in anchor.get('boxes',[])]
            abox=[x for x in abox if x]
            shared=bool(candidate_set&indices);geom=bool(any(_overlap(target,x) for x in abox))
            if not shared and not geom:continue
            overlapping.append(e['id'])
            if line not in (anchor.get('line_ids') or []):continue
            # A token-anchored event must own exactly this occurrence and all
            # its stored boxes must match the canonical frozen token boxes.
            token_exact=indices==candidate_set and len(abox)==len(boxes) and all(any(_same(a,b) for a in abox) for b in boxes)
            # Direct boxes are accepted only if the stored region is identical;
            # large/nearby/partially overlapping boxes are not physical proof.
            box_exact=not indices and anchor.get('method')=='direct_bbox' and len(abox)==1 and _same(abox[0],target)
            if (token_exact or box_exact) and ready and attrs['date']==day and (not hint_dir or attrs['direction']==hint_dir) and (not hints or attrs['time'] in hints):
                exact.append(e['id'])
        for idx in ids:
            foreign.extend(e['id'] for e,an,at,ready in self.events_by_word[idx] if e.get('parent_id')!=row['id'])
        for e,an,at,ready in self.events_by_line[line]:
            if e.get('parent_id')!=row['id'] and any(_overlap(target,b) for b in (_box(x) for x in an.get('boxes',[])) if b):foreign.append(e['id'])
        for g in self.gaps.get(line,[]):
            an=g['anchor'];gboxes=[_box(x) for x in an.get('boxes',[])]
            # Reuse precise existing ROI only; broader containment can be
            # handled by recovery scheduler, but is not semantic coverage.
            if set(an.get('word_indices') or [])==candidate_set or any(_same(x,target) for x in gboxes):
                result['existing_gap_ids'].append(g['gap_id'])
        result['existing_gap_ids'].sort()
        if len(exact)==1 and len(set(overlapping))==1 and not foreign:
            return dict(result,disposition='EXACT_PHYSICAL_COVERED',priority='NONE',covered=True,event_ids=exact)
        if overlapping or foreign:
            return dict(result,disposition='HOLD_PHYSICAL_CONFLICT',event_ids=sorted(set(overlapping+foreign)))
        # Tuple equality is only a possible match, never a dedup receipt. This
        # preserves repeated same-time/direction on different physical tokens.
        possible={e['id'] for h in hints for e,_,_,_ in self.by_value.get((day,h,hint_dir),[])}
        result['possible_value_ids']=sorted(possible)
        if result['existing_gap_ids']:
            return dict(result,disposition='CORRELATED_EXISTING_RECOVERY',priority='REUSE_ROI')
        if possible:
            return dict(result,disposition='POSSIBLE_VALUE_ALREADY_REPRESENTED',priority='LOW')
        lane=candidate.get('evidence',{}).get('lane',{})
        strong=len(set(lane.get('peer_lines',[]))-{line})>=3 and lane.get('support') in ('header_plus_peer','repeated_explicit_lane')
        return dict(result,disposition='UNRESOLVED_NEW_CANDIDATE',priority='HIGH' if strong else 'MEDIUM')
