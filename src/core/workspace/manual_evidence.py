"""Per-observation human decisions and evidence-bound token confirmations."""
from copy import deepcopy
from collections import Counter
from core.integration.revision_values import create_event, event_attributes, revise_event, validate_changes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.semantic.manual_gap_review import apply_gap

OBSERVATION='OBSERVATION_REVISION'
GAP='GAP_CONFIRMATION'
ROW='ROW_DATE_OVERRIDE'
ACCEPTED={'added','updated','confirmed'}


def validate_observation(action,changes,reason):
    if action not in ('CORRECT','REJECT') or not isinstance(reason,str) or not reason.strip() or len(reason)>4000:
        raise ValueError('Explicit manual action and reason required')
    if action=='REJECT':
        if changes:raise ValueError('Rejection has no editable attributes')
    else:
        validate_changes(changes)
        if not all(changes.get(k) for k in ('date','time','direction')):raise ValueError('Complete human-verified punch required')
        if 'row_id' in changes:raise ValueError('Associate the materialized event with a row after correction')


def _status(item, reason=None):
    return {**item,'status':'conflicting' if reason else 'active','conflict_reasons':[reason] if reason else []}


def apply_observations(page,items,decisions,view):
    if not items:return []
    applied=[]; dispositions={}; byid={d.get('observation_id'):d for d in decisions if d.get('observation_id')}
    for item in items:
        decision=byid.get(item['observation_id'])
        if not decision or item['source_digest']!=view['page'].get('source_digest') or view['page'].get('source_mismatch'):
            applied.append(_status(item,'OBSERVATION_SOURCE_CHANGED'));continue
        index=str(decision['input_index'])
        if index in dispositions:
            applied.append(_status(item,'OBSERVATION_ALREADY_DISPOSED'));continue
        entities={e['id']:e for e in page['entities']}
        bound=entities.get(decision.get('entity_id')) if decision['action'] in ACCEPTED else None
        result=_status(item); entity=None
        if item['action']=='REJECT':
            # Rejection of an unresolved observation cannot remove unrelated
            # parser evidence. A materialized event uses the ordinary editor.
            if bound is not None:
                applied.append(_status(item,'OBSERVATION_NOW_MATERIALIZED'));continue
        else:
            attrs=item['changes']; key=tuple(attrs[k] for k in ('date','time','direction'))
            exact=[e for e in entities.values() if e['type']=='event' and event_pairing_status(e)=='READY' and tuple(event_attributes(e)[k] for k in ('date','time','direction'))==key]
            if len(exact)>1:
                applied.append(_status(item,'DUPLICATE_EVENT'));continue
            if bound is not None and not exact:
                # A changed parser could now materialize the reading. Only an
                # unshared AI-created event is safely revisable automatically.
                shared=sum(d.get('entity_id')==bound['id'] and d['action'] in ACCEPTED for d in decisions)>1
                if shared or bound['provenance']['origin']!='ai_integration' or decision['action']!='added':
                    applied.append(_status(item,'OBSERVATION_ASSOCIATION_CHANGED'));continue
                entity=revise_event(bound,item,view)
            elif exact:
                if bound is not None and exact[0]['id']!=bound['id']:
                    applied.append(_status(item,'OBSERVATION_ASSOCIATION_CHANGED'));continue
                # Explicit manual affirmation of an existing exact event, not
                # creation of a duplicate. Preserve its identity and provenance.
                entity=revise_event(exact[0],item,view)
            else:entity=create_event(item,page,view)
            day=attrs['date']; rows={e['parent_id'] for e in entities.values() if e['type']=='date' and e['value'].get('date')==day}
            if len(rows)==1:
                entity['parent_id']=next(iter(rows));entity['value']['daily_row_id']=entity['parent_id']
            entities[entity['id']]=entity;page['entities']=list(entities.values());result['effective_entity_id']=entity['id']
        dispositions[index]={'action':item['action'],'observation_id':item['observation_id'],'revision_id':item['revision_id'],
            'entity_id':entity['id'] if entity else None}
        applied.append(result)
    page['manual_ai_dispositions']=dispositions
    return applied


def gap_payload(page,gap_id,reason):
    if not isinstance(reason,str) or not reason.strip() or len(reason)>4000:raise ValueError('Explicit manual reason required')
    gap=next((g for g in page['gaps'] if g['gap_id']==gap_id),None)
    if (not gap or gap.get('type')!='ocr_quality' or gap.get('reason') not in ('low_confidence_date_or_clock','low_confidence_attendance_token')
            or gap['status']!='OPEN' or not gap.get('reviewable') or not gap.get('anchor',{}).get('word_indices')
            or not str((gap.get('ocr_evidence') or {}).get('text','')).strip()):
        raise ValueError('Only a visible low-confidence OCR reading can be confirmed')
    return {'gap_id':gap_id,'gap_fingerprint':fingerprint(gap),'gap_evidence_identity':_gap_identity(gap),'reason':reason.strip()}


def _gap_identity(gap):
    return fingerprint([gap.get('gap_id'),gap.get('base_revision'),gap.get('anchor'),gap.get('ocr_evidence')])


def correction_gap_payload(page,gap_id,target,reason):
    values=gap_payload(page,gap_id,reason)
    gap=next(g for g in page['gaps'] if g['gap_id']==gap_id)
    if not target or not set(gap['anchor']['word_indices']).intersection(target.get('anchor',{}).get('word_indices',[])):
        raise ValueError('Selected correction is not bound to this OCR token')
    return values



def _same_box(left,right):
    return (isinstance(left,(list,tuple)) and isinstance(right,(list,tuple)) and
            len(left)==len(right)==4 and all(isinstance(a,(int,float)) and isinstance(b,(int,float))
                and abs(a-b)<1e-8 for a,b in zip(left,right)))


def _recovery_evidence(page,gap,binding):
    # This is intentionally a fail-closed, single-token contract. Admission
    # supplies an accepted independent proof; replay binds it to live evidence.
    if not isinstance(binding,dict) or binding.get('schema')!='nursind.ocr_gap_recovery_binding.v1':
        return False
    ctx=page.get('integration_context') or {}; source=ctx.get('page') or {}; layout=ctx.get('spatial_context') or {}
    idx=binding.get('word_index'); rev=binding.get('layout_revision'); anchor=gap.get('anchor') or {}
    if (source.get('source_mismatch') or not binding.get('source_digest') or
        source.get('source_digest')!=binding['source_digest'] or page.get('page_ref')!=binding.get('page_ref') or
        not rev or (page.get('geometry') or {}).get('layout_revision')!=rev or anchor.get('layout_revision')!=rev or
        tuple(anchor.get('word_indices') or ())!=(idx,) or len(anchor.get('boxes') or [])!=1):
        return False
    box=anchor['boxes'][0]
    words=[w for w in layout.get('words',[]) if w.get('word_index')==idx]
    if len(words)!=1 or fingerprint(words[0])!=binding.get('word_digest'):return False
    word=words[0]
    if not layout.get('width') or not layout.get('height'):return False
    raw_box=[word['x0'],word['y0'],word['x1'],word['y1']]
    norm=[raw_box[0]/layout['width'],raw_box[1]/layout['height'],raw_box[2]/layout['width'],raw_box[3]/layout['height']]
    if not _same_box(box,norm) or not _same_box(box,binding.get('bbox')):return False
    if (gap.get('ocr_evidence') or {}).get('text')!=word.get('text'):return False
    entities={e['id']:e for e in page['entities'] if not e.get('excluded')}
    target=entities.get(binding.get('target_id')); row=entities.get(binding.get('row_id'))
    if (not target or fingerprint(target)!=binding.get('target_digest') or not row or
        row.get('type')!='daily_row' or fingerprint(row)!=binding.get('row_digest') or
        target.get('parent_id')!=row['id'] or idx not in (row.get('anchor') or {}).get('word_indices',[])):
        return False
    dates=[d for d in entities.values() if d['type']=='date' and d.get('parent_id')==row['id']]
    reading=binding.get('reading')
    if not isinstance(reading,list) or len(reading)!=3 or len(dates)!=1 or dates[0]['value'].get('date')!=reading[0] or dates[0]['value'].get('weekday_mismatch'):
        return False
    target_anchor=target.get('anchor') or {}
    exact_anchor=(tuple(target_anchor.get('word_indices') or ())==(idx,) and target_anchor.get('layout_revision')==rev and
                  len(target_anchor.get('boxes') or [])==1 and _same_box(target_anchor['boxes'][0],box))
    # A date can be anchored by separate weekday and day tokens. The
    # whole date entity remains fingerprint-bound; the confirmed word must
    # still match its own exact box within that ordered anchor.
    if target['type']=='date' and target_anchor.get('layout_revision')==rev:
        indices=target_anchor.get('word_indices') or []; boxes=target_anchor.get('boxes') or []
        exact_anchor=(len(indices)==len(boxes) and indices.count(idx)==1 and _same_box(boxes[indices.index(idx)],box))
    proof=binding.get('proof') or {}; kind=proof.get('kind')
    if kind=='accepted_manual_recovery':
        import re
        raw=word.get('text') or ''
        # A prior clock-only visual proof cannot certify an unrelated suffix
        # or a packed second clock. Those require separate whole-token review.
        if (not raw or re.search(r'[-/\s]',raw) or
            len(re.findall(r'(?<!\d)\d{1,2}:\d{2}(?!\d)',raw))>1):
            return False
        parents=[r for r in page.get('entity_revisions',[]) if r.get('revision_id')==proof.get('parent_revision')]
        if len(parents)!=1:return False
        parent=parents[0]; vp=parent.get('visual_proof') or {}
        parent_payload={k:v for k,v in parent.items() if k not in ('status','conflict_reasons','effective_entity_id')}
        if (not proof.get('parent_lot') or fingerprint(parent_payload)!=proof.get('parent_source_payload_digest') or
            fingerprint([proof['parent_lot'],binding['page_ref'],'history',parent_payload])!=proof.get('parent_source_id')):
            return False
        if (parent.get('status')!='active' or parent.get('effective_entity_id')!=target['id'] or
            parent.get('source_digest')!=binding['source_digest'] or parent.get('action') not in ('CREATE','UPDATE') or
            fingerprint(vp)!=proof.get('parent_visual_digest') or vp.get('raw_word_sha')!=binding['word_digest'] or
            vp.get('layout_revision')!=rev or vp.get('word_index')!=idx or not _same_box(vp.get('visual_bbox'),raw_box)):
            return False
        if not exact_anchor and (target_anchor.get('word_indices') or
                not _same_box((target.get('observed_position') or {}).get('bbox'),box) or
                not _same_box((parent.get('changes',{}).get('position') or {}).get('bbox'),box)):return False
    elif kind=='manual_visual_confirmation':
        if not exact_anchor or not proof.get('ledger_sha256') or not proof.get('image_sha256') or not proof.get('printed'):
            return False
    elif kind=='approved_ocr_overlay':
        overlay=word.get('ocr_recovery') or {}
        if (not exact_anchor or overlay.get('kind') not in ('visual_change','corroborated') or
            not overlay.get('review_ref') or fingerprint(overlay)!=proof.get('overlay_digest') or
            reading[1]!=overlay.get('proposed') or target['type']!='event'):return False
        # An overlay corrects a clock, not unknown qualifiers or packed tokens.
        import re
        if not re.fullmatch(r'[EUeu]?\d{1,2}[:.,]\d{2}',word.get('text','')):return False
    else:return False
    events=[e for e in entities.values() if e['type']=='event']
    if target['type']=='event':
        if event_pairing_status(target)!='READY' or [event_attributes(target)[k] for k in ('date','time','direction')]!=reading:
            return False
        for e in events:
            if e['id']==target['id']:continue
            if (idx in (e.get('anchor') or {}).get('word_indices',[]) or
                _same_box((e.get('observed_position') or {}).get('bbox'),box) or
                (event_pairing_status(e)=='READY' and [event_attributes(e)[k] for k in ('date','time','direction')]==reading)):
                return False
    elif target['type']=='date':
        if not exact_anchor or target['id']!=dates[0]['id'] or reading[1:]!=[None,None]:return False
        dependents=[e for e in events if e.get('parent_id')==row['id']]
        if any(event_pairing_status(e)!='READY' or event_attributes(e)['date']!=reading[0] for e in dependents):
            return False
        if {e['id']:fingerprint(e) for e in dependents}!=binding.get('dependent_events'):return False
    else:return False
    return True


def recovery_gap_payload(page,gap_id,reason,binding):
    values=gap_payload(page,gap_id,reason)
    gap=next(g for g in page['gaps'] if g['gap_id']==gap_id)
    if not _recovery_evidence(page,gap,binding):
        raise ValueError('Accepted OCR recovery does not prove the current token and derived entity')
    return {**values,'recovery_binding':deepcopy(binding)}


def apply_confirmations(page,items):
    applied=[]
    for item in items:
        gap=next((g for g in page['gaps'] if g['gap_id']==item['gap_id']),None)
        if (not gap or page['integration_context']['page'].get('source_mismatch')
            or page['integration_context']['page'].get('source_digest')!=item['source_digest']
            or _gap_identity(gap)!=item.get('gap_evidence_identity')):
            applied.append(_status(item,'GAP_EVIDENCE_CHANGED'));continue
        if 'recovery_binding' in item and not _recovery_evidence(page,gap,item['recovery_binding']):
            applied.append(_status(item,'OCR_RECOVERY_EVIDENCE_CHANGED'));continue
        if gap['status'] in ('RESOLVED','COVERED','REDUNDANT') and item.get('from_correction'):
            applied.append(_status(item));continue
        if fingerprint(gap)!=item['gap_fingerprint']:
            applied.append(_status(item,'GAP_EVIDENCE_CHANGED'));continue
        updated=apply_gap(gap,{gap['gap_id']:item['gap_fingerprint']})
        if updated['status']!='MANUAL_CLOSED':
            applied.append(_status(item,'GAP_NOT_CONFIRMABLE'));continue
        updated['manual_confirmation_revision']=item['revision_id']
        updated['resolution_origin']='manual_integration'
        page['gaps']=[updated if g['gap_id']==gap['gap_id'] else g for g in page['gaps']]
        applied.append(_status(item))
    return applied


def apply_row_dates(page,items,view):
    """Correct a bound date entity, and only its explicit daily-row dependents."""
    from datetime import date
    from core.parsing import calendar_dow
    applied=[]; changed={}
    for item in items:
        entities={e['id']:e for e in page['entities']}
        target=entities.get(item['target_id'])
        if (not target or target['type']!='date' or fingerprint(target)!=item['expected_entity']
            or item['source_digest']!=view['page'].get('source_digest')
            or view['page'].get('source_mismatch')):
            applied.append(_status(item,'ROW_DATE_EVIDENCE_CHANGED'));continue
        row=target['parent_id']; old=target['value'].get('date'); full=item['changes']['date']
        dependent=[e for e in entities.values() if e['type']=='event' and e['parent_id']==row and not e.get('excluded')]
        if any(event_attributes(e)['date'] not in (None,old,full) or
               (e.get('attribute_provenance',{}).get('date',{}).get('origin')=='manual_integration' and event_attributes(e)['date']!=full) for e in dependent):
            applied.append(_status(item,'ROW_DATE_DEPENDENCY_CONFLICT'));continue
        replacement=deepcopy(target); replacement.setdefault('base_value',deepcopy(target['value']))
        dt=date.fromisoformat(full);replacement['value']['date']=full
        if 'day' in replacement['value']:replacement['value']['day']=dt.day
        if 'dow' in replacement['value']:replacement['value']['dow']=calendar_dow(dt)
        replacement.setdefault('attribute_provenance',{})['date']={'origin':'manual_integration','revision_id':item['revision_id'],'previous_value':old,'value':full,'reason':item['reason']}
        replacement['revision_ids']=[*replacement.get('revision_ids',[]),item['revision_id']]
        entities[target['id']]=replacement
        updated=[]
        for event in dependent:
            revision={**item,'changes':{'date':full,'row_id':row}}
            corrected=revise_event(event,revision,view);entities[event['id']]=corrected;updated.append(event['id'])
        def keys(events):
            return Counter((e['value'].get('event_ts'),e['value'].get('event_kind')) for e in events if e['type']=='event' and event_pairing_status(e)=='READY')
        before,after=keys(page['entities']),keys(entities.values())
        if any(n>1 and n>before[key] for key,n in after.items()):applied.append(_status(item,'DUPLICATE_EVENT'));continue
        page['entities']=list(entities.values());changed.update({ident:item['revision_id'] for ident in updated})
        applied.append({**_status(item),'effective_entity_id':target['id'],'dependent_entity_ids':updated})
    return applied,changed


def clock_candidate_payload(page,gap_id,changes,reason):
    """Explicit visual reconstruction of an unrepresented ambiguous token."""
    gap=next((g for g in page['gaps'] if g['gap_id']==gap_id),None)
    if (not gap or gap.get('type')!='unresolved_event' or gap.get('reason')!='ambiguous_ocr_clock_token'
            or gap['status']!='OPEN' or not gap.get('anchor',{}).get('word_indices') or not gap['anchor'].get('boxes')):
        raise ValueError('Select an anchored ambiguous punch candidate')
    row=gap.get('parent_id')
    validate_changes(changes)
    if (not all(changes.get(k) for k in ('date','time','direction')) or changes.get('row_id')!=row
            or not any(e['id']==row and e['type']=='daily_row' for e in page['entities'])
            or not any(e['type']=='date' and e['parent_id']==row and e['value'].get('date')==changes['date'] for e in page['entities'])):
        raise ValueError('Verified date and explicit daily row association required')
    return dict(gap_id=gap_id,identity=_gap_identity(gap),row_id=row,reason=reason.strip())


def apply_clock_candidate_resolutions(page, revisions):
    """Close only the token-specific semantic and OCR gaps after a verified event exists."""
    entities={e['id']:e for e in page['entities'] if not e.get('excluded')}
    for item in revisions:
        proof=item.get('clock_candidate_resolution')
        if not proof or item.get('status')!='active':continue
        gap=next((g for g in page['gaps'] if g['gap_id']==proof['gap_id']),None)
        event=entities.get(item.get('effective_entity_id'))
        if not gap or not event or _gap_identity(gap)!=proof['identity'] or item['source_digest']!=page['integration_context']['page'].get('source_digest'):
            continue
        attrs=event_attributes(event); row=proof['row_id']
        if (event_pairing_status(event)!='READY' or event['parent_id']!=row or
                not any(e['type']=='date' and e['parent_id']==row and e['value'].get('date')==attrs['date'] for e in entities.values())):continue
        event['anchor']=deepcopy(gap['anchor'])
        event['anchor']['method']='manual_confirmed_token'
        gap.update(status='RESOLVED',resolved_by=[event['id']],resolution_origin='manual_integration',resolution_method='manual_clock_candidate')
        words=set(gap['anchor']['word_indices'])
        for sibling in page['gaps']:
            anchor=sibling.get('anchor') or {}
            if (sibling.get('type')=='ocr_quality' and sibling.get('reason') in ('low_confidence_attendance_token','ambiguous_ocr_clock_token')
                    and anchor.get('layout_revision')==gap['anchor'].get('layout_revision') and set(anchor.get('word_indices',[]))==words):
                sibling.update(status='RESOLVED',resolved_by=[event['id']],resolution_origin='manual_integration',resolution_method='manual_clock_candidate')
