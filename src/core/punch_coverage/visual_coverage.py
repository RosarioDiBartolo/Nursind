"""Independent, evidence-only visual coverage. No OCR, date inference or publication."""
from collections import Counter, defaultdict
import re
import numpy as np
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import Identity
from core.punch_coverage.inventory import normalized_words, punch_bands, in_band, CLOCK
from core.punch_coverage.missing_token_geometry import segment
from core.punch_coverage.missing_token_shadow import _heads, _scope

POLICY = 'visual-coverage.v1'
MIN_RECIPROCAL = .50
MAX_CANDIDATES = 2000


def area(b):
    return max(0,b[2]-b[0])*max(0,b[3]-b[1])


def coverage_edges(groups, tokens):
    """Retain *all* overlaps. Only a mutually substantial one-to-one match
    explains geometry, never content or the number of printed events."""
    token_boxes=np.asarray(tokens,dtype=float).reshape((-1,4))
    words=defaultdict(list); by_group=[]
    for i,b in enumerate(groups):
        if len(tokens):
            inter=np.maximum(0,np.minimum(token_boxes[:,2],b[2])-np.maximum(token_boxes[:,0],b[0]))*np.maximum(0,np.minimum(token_boxes[:,3],b[3])-np.maximum(token_boxes[:,1],b[1]))
            overlaps=[]
            for j in np.flatnonzero(inter>0):
                f=float(inter[j]/area(b)); g=float(inter[j]/area(tokens[j])); overlaps.append((int(j),f,g))
                if f>=.5:words[int(j)].append(i)
        else:overlaps=[]
        by_group.append(overlaps)
    return by_group, words


def _role(box, words, headings, explicit, bands):
    role=_scope(box,headings,explicit)
    if role!='accounting_context' and in_band(box,bands):return 'attendance_context'
    return role


def inspect(identity, layout, gray, dpi, *, entities=(), frame_bound=True, provisional=False):
    """Every glyph run is independently segmented. A missing or unknown frame
    remains unresolved; never match guessed coordinates or claim completeness."""
    runs,raster_status,limits=segment(gray,dpi); h,w=gray.shape
    groups=[tuple(v/s for v,s in zip(r.box,(w,h,w,h))) for r in runs]
    words=[]
    if frame_bound or provisional:
        if fingerprint(layout)!=identity.layout_revision or (frame_bound and layout.get('rotation_ccw')!=identity.rotation_ccw):
            raise ValueError('layout_identity_mismatch')
        if abs(w-identity.width*dpi/72)>3 or abs(h-identity.height*dpi/72)>3:raise ValueError('raster_frame_mismatch')
        words,invalid=normalized_words(layout,identity)
        if invalid:limits.append('invalid_token_geometry')
        words=[x for x in words if x['box']]
    if not frame_bound:limits.append('orientation_or_layout_unbound')
    if len(words)>8000:raise ValueError('word_budget')
    headings,explicit=_heads(words); bands=punch_bands(words)
    edges, owners=coverage_edges(groups,[x['box'] for x in words]); seen=Counter(); candidates=[]; occupancy=defaultdict(list)
    if provisional:
        matched=[i for i,v in enumerate(edges) if sum(f>=.5 and t>=.5 and len(owners[j])==1 for j,f,t in v)==1]
        tiles={(int((groups[i][0]+groups[i][2])*1.5),int((groups[i][1]+groups[i][3])*1.5)) for i in matched}
        provisional=len(matched)>=12 and len(matched)>=.50*len(groups) and len(tiles)>=4
        if provisional:limits.append('provisional_raster_alignment_not_proof')
        else:words=[];headings=[];explicit=[];bands=[];edges,owners=coverage_edges(groups,[])
    for e in entities:
        if e.get('type')!='event' or e.get('excluded'):continue
        a=e.get('anchor') or {}
        if a.get('layout_revision')!=identity.layout_revision:continue
        for idx in a.get('word_indices') or ():occupancy[idx].append(e.get('id'))
    def add(reason,box,scope,details):
        seen[reason]+=1
        if len(candidates)>=MAX_CANDIDATES:return
        candidates.append(dict(id=fingerprint([POLICY,identity.record()['id'],reason,box,details]),kind=reason,bbox=box,scope=scope,status='OPEN',evidence=details))
    for i,(run,b,overlap) in enumerate(zip(runs,groups,edges)):
        scope=_role(b,words,headings,explicit,bands)
        strongest=sorted(overlap,key=lambda x:(-x[1],-x[2],x[0]))[:12]
        detail=dict(glyphs=run.glyphs,ink=run.ink,paired_marks=run.paired_marks,overlap=[dict(word_index=words[j]['word_index'],group_fraction=round(f,4),token_fraction=round(t,4),groups_in_token=len(owners[j])) for j,f,t in strongest])
        if not frame_bound and not provisional:
            add('visible_group_frame_unbound',b,scope,detail);continue
        reciprocal=[j for j,f,t in overlap if f>=MIN_RECIPROCAL and t>=MIN_RECIPROCAL and len(owners[j])==1]
        if len(reciprocal)==1:
            seen['geometric_match_only']+=1
            continue
        containing_multi=any(f>=.5 and len(owners[j])>1 for j,f,t in overlap)
        reason='token_spans_multiple_visual_groups' if containing_multi else 'no_token_ink' if not overlap else 'ambiguous_partial_token_overlap'
        add(reason,b,scope,detail)
    for word in words:
        box=word['box']; scope=_role(box,words,headings,explicit,bands); raw=str(word.get('text','')).strip()
        clocks=list(CLOCK.finditer(raw)); explicit_clock=any(m['dir'] or m['compact'] for m in clocks)
        if not (scope=='attendance_context' or explicit_clock):continue
        if re.fullmatch(r'[-./|\s]+',raw):continue
        represented=occupancy[word['word_index']]
        # A word anchor alone is not occurrence coverage. Count observed clock forms,
        # and retain malformed text in an expected lane even if confidence is 100.
        if not clocks:
            add('attendance_lane_token_semantics_unverified',box,scope,dict(word_index=word['word_index'],confidence=word.get('confidence'),event_anchors=represented));continue
        if len(set(represented))<len(clocks):
            add('token_occurrence_not_accounted_for',box,scope,dict(word_index=word['word_index'],clock_forms=len(clocks),event_anchors=represented))
    if sum(seen.values())-seen['geometric_match_only']>MAX_CANDIDATES:limits.append('candidate_budget_exceeded')
    return dict(policy=POLICY,identity=identity.record(),coordinate_frame='upright_layout_normalized_top_left' if frame_bound else 'pdf_raster_normalized_top_left_unbound',raster_status=raster_status,frame_bound=frame_bound,provisional_alignment=provisional,limits=list(dict.fromkeys(limits)),glyph_runs=len(groups),tokens=len(words),counts=dict(seen),candidates=candidates,status='HOLD' if limits else 'CANDIDATES' if candidates else 'INDETERMINATE',coverage_complete_claimed=False)
