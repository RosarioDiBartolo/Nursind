"""Evidence-bound replay of localized missing daily rows.

Automated detection is admitted as an immutable source; human decisions replay
above automatic recovery. No guessed attendance event is ever materialized.
"""
from copy import deepcopy
from dataclasses import asdict
from datetime import date
import math

from core.integration.revision_values import create_event, event_attributes, validate_changes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import SpatialAnchor, entity_id, event_pairing_status
from core.parsing import calendar_dow

CANDIDATE = 'MISSING_ROW_CANDIDATE'
RESOLUTION = 'MISSING_ROW_RESOLUTION'
KIND = 'missing_daily_row'


def _status(item, reason=None):
    return {**item, 'status': 'conflicting' if reason else 'active', 'conflict_reasons': [reason] if reason else []}


def _box(value):
    if not isinstance(value, (list, tuple)) or len(value) != 4:
        raise ValueError('Bounding box normalized to the OCR layout is required')
    if any(type(n) not in (int,float) or not math.isfinite(n) for n in value):
        raise ValueError('Invalid row bounding box')
    x0,y0,x1,y1=value
    if not (0 <= x0 < x1 <= 1 and 0 <= y0 < y1 <= 1):
        raise ValueError('Invalid row bounding box')
    return list(value)


def candidate_identity(gap):
    evidence=gap['row_evidence']
    return fingerprint([gap['gap_id'],evidence.get('expected_date'),evidence.get('bbox'),
                        evidence.get('source_digest'),evidence.get('layout_revision'),evidence.get('witness_identity')])


def candidate_source(page,gap):
    view=page['integration_context']; evidence=gap.get('row_evidence') or {}
    if (gap.get('type')!=KIND or gap.get('page_ref')!=page['page_ref'] or
            gap.get('status')!='OPEN' or gap.get('base_revision')!=view['revision'] or
            evidence.get('source_digest')!=view['page'].get('source_digest') or
            evidence.get('layout_revision')!=page['geometry'].get('layout_revision') or
            not evidence.get('witness_identity') or not evidence.get('bbox_hypothesized') or
            not evidence.get('expected_date') or not evidence.get('source_digest')):
        raise ValueError('Missing-row candidate evidence is not bound to this page')
    date.fromisoformat(evidence['expected_date']);_box(evidence['bbox'])
    if gap.get('anchor',{}).get('layout_revision')!=evidence['layout_revision'] or not gap['anchor'].get('boxes'):
        raise ValueError('Missing-row candidate has no verified coordinate space')
    for box in gap['anchor']['boxes']:_box(box)
    ident=candidate_identity(gap)
    return dict(operation=CANDIDATE,workspace_after_ai=True,page_ref=page['page_ref'],
                revision=view['revision'],source_digest=evidence['source_digest'],source_origin='parser',
                gap=deepcopy(gap),candidate_identity=ident,revision_id=fingerprint([CANDIDATE,ident]))


def resolution_source(page,gap,action,day,events,reason,bbox=None,*,automatic=False,proof=None):
    if action not in ('ABSENT','EMPTY','RECONSTRUCT') or not isinstance(reason,str) or not reason.strip() or len(reason)>4000:
        raise ValueError('Explicit row action and reason required')
    if automatic and (action!='RECONSTRUCT' or not proof):raise ValueError('Automatic recovery requires positive OCR evidence')
    if gap.get('type')!=KIND or gap['status']!='OPEN':raise ValueError('Missing-row gap is not open')
    expected=gap['row_evidence']['expected_date']; view=page['integration_context']
    if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
        raise ValueError('Source not verified')
    if action=='ABSENT':
        if events:raise ValueError('Absent row cannot contain punches')
        day=None
    else:
        validate_changes({'date':day})
        if not day or day[:7]!=expected[:7]:raise ValueError('Row date must be in the verified period')
    events=[] if events is None else events
    if not isinstance(events,list) or len(events)>100 or (action=='RECONSTRUCT')!=bool(events):
        raise ValueError('Reconstruct requires at least one explicit punch; absence/empty require none')
    values=[]; seen=set()
    for event in events:
        if not isinstance(event,dict) or not event.get('time') or event.get('direction') not in ('E','U'):
            raise ValueError('A verified clock and direction are required')
        attrs={'date':day,'time':event['time'],'direction':event['direction']};validate_changes(attrs)
        key=(attrs['time'],attrs['direction'])
        if key in seen:raise ValueError('Duplicate punch in missing row')
        seen.add(key);values.append({'time':attrs['time'],'direction':attrs['direction']})
    ident=candidate_identity(gap)
    if automatic and day!=expected:raise ValueError('Automatic date differs from calendar witness')
    if bbox is not None:_box(bbox)
    origin='parser' if automatic else 'manual_integration'
    return dict(operation=RESOLUTION,workspace_after_ai=True,page_ref=page['page_ref'],revision=view['revision'],
                source_digest=view['page']['source_digest'],source_origin=origin,gap_id=gap['gap_id'],
                candidate_identity=ident,action=action,date=day,events=values,reason=reason.strip(),bbox=bbox,
                automatic=automatic,proof=proof,revision_id=fingerprint([RESOLUTION,ident,origin]))


def _entity(page,kind,key,value,parent,anchor,source):
    ref=page['page_ref']
    return dict(id=entity_id(ref,kind,key),type=kind,page_ref=ref,parent_id=parent,value=value,
                provenance=dict(origin=source['source_origin'],integration_id=source['revision_id']),anchor=anchor)


def _date_nodes(page,day):
    return [e for e in page['entities'] if e['type']=='date' and not e.get('excluded') and e['value'].get('date')==day]


def _materialize(page,gap,item):
    """All-or-nothing row reconstruction; never revise an existing reading."""
    day=item['date']; expected=gap['row_evidence']['expected_date']; action=item['action']; view=page['integration_context']
    if action=='ABSENT':
        if _date_nodes(page,expected) or any(e['type']=='event' and not e.get('excluded') and event_attributes(e)['date']==expected for e in page['entities']):
            raise ValueError('ROW_PRESENT_CONFLICT')
        return None,[]
    dated=_date_nodes(page,day)
    rows={e['parent_id'] for e in dated}
    if len(rows)>1:raise ValueError('AMBIGUOUS_EXISTING_ROW')
    if day!=expected and _date_nodes(page,expected):raise ValueError('EXPECTED_ROW_PRESENT')
    entities={e['id']:e for e in page['entities']}
    row_id=next(iter(rows),None)
    current=[e for e in entities.values() if e['type']=='event' and not e.get('excluded') and (event_attributes(e)['date']==day or row_id is not None and e['parent_id']==row_id)]
    requested={(e['time'],e['direction']) for e in item['events']}
    existing={}
    for entity in current:
        attrs=event_attributes(entity); key=(attrs['time'],attrs['direction'])
        if event_pairing_status(entity)!='READY' or attrs['date']!=day or key not in requested or key in existing:
            raise ValueError('EXISTING_PUNCH_CONFLICT')
        if entity['parent_id'] not in (page['page_ref'],row_id):raise ValueError('EXISTING_ROW_CONFLICT')
        # Do not silently reparent a prior human event revision.
        if entity['parent_id']==page['page_ref'] and (entity['provenance']['origin']=='manual_integration' or entity.get('attribute_provenance',{}).get('row_id',{}).get('origin')=='manual_integration'):
            raise ValueError('MANUAL_EVENT_ASSOCIATION_CONFLICT')
        existing[key]=entity
    if not row_id:
        layout=page['geometry']['layout_revision']; bbox=item.get('bbox') or gap['row_evidence']['bbox']
        anchor=asdict(SpatialAnchor(layout_revision=layout,boxes=[_box(bbox)],method='manual_row_bbox' if item.get('bbox') else 'hypothesized_row_bbox'))
        row=_entity(page,'daily_row',['missing_row',gap['gap_id']],{'line':None,'missing_row_recovered':True,'absence_evidence':action=='EMPTY'},page['page_ref'],anchor,item)
        row_id=row['id'];entities[row_id]=row
        dt=date.fromisoformat(day)
        node=_entity(page,'date',['missing_row',gap['gap_id']],{'date':day,'day':dt.day,'dow':calendar_dow(dt)},row_id,asdict(SpatialAnchor()),item)
        entities[node['id']]=node
    ids=[]
    for ev in item['events']:
        key=(ev['time'],ev['direction'])
        if key in existing:
            event=deepcopy(existing[key]);event['parent_id']=row_id;event['value']['daily_row_id']=row_id
        else:
            sub={**item,'revision_id':fingerprint([item['revision_id'],key]),'changes':{'date':day,**ev,'row_id':row_id}}
            event=create_event(sub,page,view)
            if item.get('automatic'):
                witness=next(w for w in item['proof']['events'] if (w['time'],w['direction'])==key)
                event['anchor']=asdict(SpatialAnchor(layout_revision=page['geometry']['layout_revision'],
                    boxes=[_box(witness['bbox'])],word_indices=list(witness['word_indices']),method='tokens'))
        entities[event['id']]=event;ids.append(event['id'])
    page['entities']=list(entities.values())
    return row_id,ids


def replay_missing_rows(page,items,original=None):
    """Insert candidate gaps and replay at most one resolution per gap."""
    if not items:return []
    view=page['integration_context']; layout=page['geometry'].get('layout_revision'); src=view['page'].get('source_digest')
    results=[]; candidates={}; resolutions={}
    fresh=None
    if original is not None:
        from core.workspace.missing_row_detection import detect_missing_rows
        fresh={g['gap_id']:candidate_identity(g) for g in detect_missing_rows(original)}
    for item in items:
        if item['operation']==CANDIDATE:
            gap=item['gap']; evidence=gap['row_evidence']
            if (src and not view['page'].get('source_mismatch') and item['source_digest']==src and
                    evidence['layout_revision']==layout and item['revision']==view['revision'] and item['candidate_identity']==candidate_identity(gap)
                    and (fresh is None or fresh.get(gap['gap_id'])==item['candidate_identity'])):
                candidates[gap['gap_id']]=deepcopy(gap)
        elif item['operation']==RESOLUTION:
            resolutions.setdefault(item['gap_id'],[]).append(item)
    for gap_id,gap in candidates.items():
        existing=next((g for g in page['gaps'] if g['gap_id']==gap_id),None)
        if existing is not None:
            if candidate_identity(existing)!=candidate_identity(gap):continue
            gap=existing
        else:page['gaps'].append(gap)
        applicable=resolutions.pop(gap_id,[])
        chosen=next((x for x in reversed(applicable) if not x.get('automatic')),applicable[-1] if applicable else None)
        for item in applicable:
            if item is not chosen:
                results.append({**item,'status':'superseded','conflict_reasons':[]})
        if chosen is None:continue
        if chosen['candidate_identity']!=candidate_identity(gap) or chosen['source_digest']!=src:
            results.append(_status(chosen,'ROW_EVIDENCE_CHANGED'));continue
        if chosen.get('automatic'):
            from core.workspace.missing_row_detection import recover_candidate
            verified=recover_candidate(original,gap) if original is not None else None
            if not verified or fingerprint(verified)!=fingerprint(chosen.get('proof')):
                results.append(_status(chosen,'AUTOMATIC_ROW_PROOF_CHANGED'));continue
        try:
            row,ids=_materialize(page,gap,chosen)
        except (ValueError,TypeError,KeyError) as exc:
            results.append(_status(chosen,str(exc)));continue
        gap['row_resolution']=dict(action=chosen['action'],date=chosen['date'],entity_id=row,event_ids=ids,
                                   origin=chosen['source_origin'],revision_id=chosen['revision_id'],reason=chosen['reason'])
        results.append({**_status(chosen),'effective_entity_id':row,'dependent_entity_ids':ids})
    for items in resolutions.values():
        results.extend(_status(i,'ROW_EVIDENCE_CHANGED') for i in items if not i.get('automatic'))
    return results


def finalize_missing_rows(page):
    """Validate the closure again after ordinary event/row edits and proof replay."""
    entities={e['id']:e for e in page['entities'] if not e.get('excluded')}
    for gap in page['gaps']:
        if gap['type']!=KIND:continue
        resolution=gap.get('row_resolution')
        if not resolution:continue
        for k in ('resolved_by','resolution_method','resolution_origin'):gap.pop(k,None)
        gap['status']='OPEN'
        row=resolution['entity_id']; ids=resolution['event_ids']; action=resolution['action']
        if action=='ABSENT':
            expected=gap['row_evidence']['expected_date']
            valid=not _date_nodes(page,expected) and not any(e['type']=='event' and event_attributes(e)['date']==expected for e in entities.values())
        else:
            dates={e['value'].get('date') for e in entities.values() if e['type']=='date' and e['parent_id']==row}
            live=[e for e in entities.values() if e['type']=='event' and e['parent_id']==row]
            valid=row in entities and len(dates)==1 and (bool(live) if action=='RECONSTRUCT' else not live) and all(i in entities and entities[i]['parent_id']==row and event_pairing_status(entities[i])=='READY' and event_attributes(entities[i])['date'] in dates for i in ids)
        if valid:
            gap.update(status='RESOLVED',resolved_by=([row]+ids if row else []),resolution_method='explicit_daily_row_resolution',resolution_origin=resolution['origin'])
    row_gaps=[g for g in page['gaps'] if g['type']==KIND]
    if row_gaps:
        from calendar import monthrange
        months={g['row_evidence']['expected_date'][:7] for g in row_gaps}
        if len(months)==1:
            month=next(iter(months));year,number=map(int,month.split('-'));expected=monthrange(year,number)[1]
            represented={e['value']['date'] for e in entities.values() if e['type']=='date' and str(e['value'].get('date','')).startswith(month+'-')}
            absent={g['row_evidence']['expected_date'] for g in row_gaps if g['status']=='RESOLVED' and g.get('row_resolution',{}).get('action')=='ABSENT'}-represented
            page['quality']['daily_row_coverage']=dict(basis='estimated_dense_calendar',expected_calendar_days=expected,
                represented_date_rows=len(represented),confirmed_absent_days=len(absent),
                unresolved_hypotheses=sum(g['status'] in ('OPEN','CONFLICTING') for g in row_gaps),
                undetermined_days=max(0,expected-len(represented)-len(absent)))
