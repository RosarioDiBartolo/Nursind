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


def apply_confirmations(page,items):
    applied=[]
    for item in items:
        gap=next((g for g in page['gaps'] if g['gap_id']==item['gap_id']),None)
        if (not gap or page['integration_context']['page'].get('source_mismatch')
            or page['integration_context']['page'].get('source_digest')!=item['source_digest']
            or _gap_identity(gap)!=item.get('gap_evidence_identity')):
            applied.append(_status(item,'GAP_EVIDENCE_CHANGED'));continue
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
