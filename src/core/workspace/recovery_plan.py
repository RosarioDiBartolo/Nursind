"""Pure recovery task planner: scheduling hierarchy is not a gap-resolution proof."""
from collections import Counter
from math import isfinite
from core.pipeline.fingerprints import fingerprint

SCHEMA='nursind.gap_recovery_plan.v1'
PENDING={'OPEN','CONFLICTING'}
ROW_TYPES={'missing_daily_row'}
OCR_REASONS={'low_confidence_date_or_clock','low_confidence_attendance_token','ambiguous_ocr_clock_token',
             'uncertain_clock_signals','malformed_clock','ocr_layout_conflict','ocr_region_visible_ink_without_tokens'}
OCR_ACTIONS={'reread_token','reread_region','reread_row'}
RANK={'page':4,'row':3,'region':2,'token':1,'event':1}


def box(value):
    if not isinstance(value,(tuple,list)) or len(value)!=4:return None
    if any(type(x) not in (int,float) or not isfinite(x) for x in value):return None
    x0,y0,x1,y1=value
    return list(value) if 0<=x0<x1<=1 and 0<=y0<y1<=1 else None


def union(boxes):
    valid=[box(b) for b in boxes]
    if not valid or any(b is None for b in valid):return None
    return [min(b[0] for b in valid),min(b[1] for b in valid),max(b[2] for b in valid),max(b[3] for b in valid)]


def contains(outer,inner):
    return bool(outer and inner and outer[0]<=inner[0] and outer[1]<=inner[1] and outer[2]>=inner[2] and outer[3]>=inner[3])


def classify(gap):
    kind=gap.get('type');reason=gap.get('reason')
    if kind=='suspected_punch_region':
        evidence=gap.get('geometry_evidence') or {}
        disposition=evidence.get('disposition') or {}
        candidate=evidence.get('candidate') or {}
        # A likely represented/unbound or fully legible token does not benefit
        # from a second OCR. Resolve the semantic/physical association instead.
        manual=(reason=='qualified_punch_semantics_unverified' or disposition.get('priority') in ('HOLD','LOW')
                or disposition.get('disposition')=='POSSIBLE_VALUE_ALREADY_REPRESENTED'
                or candidate.get('confidence') is None or (isinstance(candidate.get('confidence'),(float,int)) and candidate['confidence']>=85))
        return ('region','manual_review') if manual else ('region','reread_region')
    if kind=='technical_blocker':
        if reason in ('source_mismatch','source_identity_missing'):return 'page','verify_source'
        return 'page','reextract_page'
    if kind in ROW_TYPES:
        return ('row','reconcile_row') if reason=='parser_missing_daily_row' else ('row','reread_row')
    if reason=='ocr_unmatched_daily_row':return 'row','reread_row'
    if kind=='ocr_quality' or reason in OCR_REASONS:
        indices=gap.get('anchor',{}).get('word_indices') or []
        multi=len(indices)>1 or len(gap.get('anchor',{}).get('boxes') or [])>1
        return ('region','reread_region') if multi or not indices else ('token','reread_token')
    if kind in {'unresolved_date','unresolved_period','unresolved_event','incomplete_event'}:
        return 'event','reconcile_event'
    return 'page','manual_review'


def plan_page(page, *, geometry_gaps=(), all_low_tokens=False):
    """Deduplicate OCR work by source/region; never close or modify a gap."""
    view=page.get('integration_context') or {}; geom=page.get('geometry') or {}
    src=view.get('page') or {}; layout=geom.get('layout_revision'); digest=src.get('source_digest')
    verified=bool(layout and digest and not src.get('source_mismatch'))
    ref=page['page_ref']; identity=dict(page_ref=ref,source_digest=digest,layout_revision=layout)
    tasks={};gap_count=0
    tokens=[]
    if all_low_tokens:
        from core.documents.ocr_recovery_policy import candidates
        frozen=view.get('spatial_context') or {}
        if verified and fingerprint(frozen)==layout and frozen.get('width') and frozen.get('height'):
            for candidate in candidates(frozen):
                coords=[v/frozen['width' if i%2==0 else 'height'] for i,v in enumerate(candidate['bbox'])]
                if not box(coords):continue
                tokens.append(dict(gap_id=fingerprint([identity,'ocr_token_candidate',candidate['word_index']]),type='ocr_quality',
                    reason='ocr_token_candidate_'+candidate['reason'],status='OPEN',diagnostic_only=True,
                    anchor=dict(layout_revision=layout,boxes=[coords],word_indices=[candidate['word_index']])))

    for gap in [*page.get('gaps',[]),*geometry_gaps,*tokens]:
        if gap.get('status') not in PENDING:continue
        gap_count+=1;scope,action=classify(gap);anchor=gap.get('anchor') or {};coords=None
        if verified and anchor.get('layout_revision')==layout:
            coords=union(anchor.get('boxes') or [])
        if scope=='page' and action=='reextract_page' and verified:coords=[0,0,1,1]
        if scope=='row' and gap.get('row_evidence'):
            e=gap['row_evidence']; b=box(e.get('bbox'))
            if verified and b and e.get('layout_revision')==layout and e.get('source_digest')==digest and coords==b:coords=b
            else:coords=None
        words=sorted({i for i in anchor.get('word_indices',[]) if isinstance(i,int)})
        status='queued'
        if not verified or action=='verify_source':status='blocked'
        elif action=='manual_review' or (action in OCR_ACTIONS and (coords is None)):status='manual'
        # Unlocalized/semantic tasks are separate; an exact OCR region can be read once.
        key=[identity,'ocr_roi',coords] if action in OCR_ACTIONS and coords else [identity,gap['gap_id'],action]
        task_id=fingerprint(key)
        task=tasks.setdefault(task_id,dict(task_id=task_id,**identity,scope=scope,action=action,status=status,
                                           bbox=coords,word_indices=words,gaps=[],deferred_by=None,depends_on=[]))
        if action in OCR_ACTIONS and coords:
            task['word_indices']=sorted(set(task['word_indices'])|set(words))
            if RANK[scope]>RANK[task['scope']]:task.update(scope=scope,action=action)
        task['gaps'].append(dict(gap_id=gap['gap_id'],fingerprint=fingerprint(gap),type=gap['type'],reason=gap.get('reason')))
    ordered=sorted(tasks.values(),key=lambda t:(-RANK[t['scope']], t['task_id']))
    # Only suppress another OCR read when a strictly larger queued region contains
    # its complete box in the exact same layout. Semantic reconciliation is not
    # satisfied by the containment and remains a separate task.
    for child in ordered:
        if child['status']!='queued' or child['action'] not in OCR_ACTIONS:continue
        parents=[parent for parent in ordered if parent['status']=='queued' and parent['task_id']!=child['task_id']
                 and parent['action'] in (*OCR_ACTIONS,'reextract_page') and RANK[parent['scope']]>RANK[child['scope']]
                 and contains(parent['bbox'],child['bbox'])]
        if parents:
            parent=min(parents,key=lambda t:(RANK[t['scope']],t['task_id']))
            child['status']='deferred';child['deferred_by']=parent['task_id'];child['depends_on']=[parent['task_id']]
    return dict(schema=SCHEMA,**identity,gap_count=gap_count,tasks=ordered,counts=dict(Counter(t['status'] for t in ordered)))


def pending_after_attempt(plan, attempted_task, proofs):
    """Return independently proved vs unproved gap IDs, without mutating state.

    Proofs must individually match the exact planned gap fingerprint and source
    identity. A task completing, or its parent covering the box, is not proof.
    """
    task=next(t for t in plan['tasks'] if t['task_id']==attempted_task)
    related=[t for t in plan['tasks'] if t['task_id']==attempted_task or t['deferred_by']==attempted_task]
    accepted=set();expected={g['gap_id']:g['fingerprint'] for t in related for g in t['gaps']}
    for proof in proofs:
        key=proof.get('gap_id')
        if (key in expected and proof.get('verified') is True and proof.get('fingerprint')==expected[key]
                and proof.get('source_digest')==task['source_digest'] and proof.get('layout_revision')==task['layout_revision']
                and proof.get('evidence_ref')):accepted.add(key)
    return dict(proved=sorted(accepted),unproved=sorted(set(expected)-accepted))
