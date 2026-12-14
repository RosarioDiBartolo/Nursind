"""Conservative page-local, one-to-one associations; never apply observations."""
from collections import Counter
from datetime import date

from core.integration.spatial_reconciliation import PDF
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import Anchors, item_box, normalize_box


def refine_position(observation, layout, *, anchors=None, include_tokens=True):
    saved = observation.get('spatial_anchor') or {}
    if saved.get('coordinate_space') != PDF or not layout:
        return None
    rotation = layout.get('rotation_ccw')
    if rotation not in (0,90,180,270): return None
    def turn(point):
        x,y = point
        return {0:(x,y),90:(y,1-x),180:(1-x,1-y),270:(1-y,x)}[rotation]
    point = turn(saved['point']) if saved.get('point') else None
    boxes=[]
    for x0,y0,x1,y1 in saved.get('boxes') or []:
        corners=[turn(p) for p in ((x0,y0),(x0,y1),(x1,y0),(x1,y1))]
        boxes.append([min(p[0] for p in corners), min(p[1] for p in corners),
                      max(p[0] for p in corners), max(p[1] for p in corners)])
    anchors = anchors if anchors is not None else Anchors(layout)
    indices=[]
    for i,word in (anchors.words.items() if include_tokens else ()):
        box=normalize_box(item_box(word),anchors.geom)
        if box and ((point and box[0]<=point[0]<=box[2] and box[1]<=point[1]<=box[3]) or
                    any(overlap(box,b) for b in boxes)):
            indices.append(i)
    return dict(layout_revision=anchors.geom['layout_revision'], boxes=boxes, point=point,
                word_indices=sorted(indices), method='pdf_rotation_and_overlap', verification='unverified')


def overlap(a,b):
    return min(a[2],b[2]) > max(a[0],b[0]) and min(a[3],b[3]) > max(a[1],b[1])


def reconcile_page(observations, entities, view):
    from core.integration.observations import candidate_matches
    result=[]
    for item in observations:
        if item.get('schema') != 'nursind.observations.v2':
            result.append({**item,'reconciliation':candidate_matches(item,entities)})
            continue
        state, candidates, method = 'UNRESOLVED', [], None
        association={}
        refined=refine_position(item, view.get('spatial_context'))
        kind=item.get('type')
        if item['status'] != 'pending' or item.get('context_changed'): state='STALE'
        elif kind == 'event':
            available=[e for e in entities if e['type']=='event' and not e.get('excluded')]
            spatial=bool(refined and (refined['point'] or refined['boxes']))
            if spatial:
                for e in available:
                    anchor=e['anchor']; point=refined['point']
                    if anchor.get('layout_revision') != refined['layout_revision']: continue
                    boxes=anchor.get('boxes') or []
                    if (any(overlap(a,b) for a in refined['boxes'] for b in boxes) or
                        point and any(b[0]<=point[0]<=b[2] and b[1]<=point[1]<=b[3] for b in boxes)):
                        candidates.append(e)
                method='position'
                rows=[]
                for e in entities:
                    if e['type']!='daily_row' or e['anchor'].get('layout_revision')!=refined['layout_revision']: continue
                    boxes=e['anchor'].get('boxes') or []; point=refined['point']
                    if any(overlap(a,b) for a in refined['boxes'] for b in boxes) or point and any(
                        b[0]<=point[0]<=b[2] and b[1]<=point[1]<=b[3] for b in boxes): rows.append(e)
                if len(rows)==1:
                    association['daily_row_id']=rows[0]['id']
                    dates=[e for e in entities if e['type']=='date' and e['parent_id']==rows[0]['id']]
                    if len(dates)==1:
                        association.update(date=dates[0]['value'].get('date'),date_entity_id=dates[0]['id'])
            else:
                # Time/direction alone never establish an identity.
                day=item.get('day'); full=item.get('date')
                if day is not None or full:
                    for e in available:
                        value=e['value']; timestamp=str(value.get('event_ts') or '')
                        matches_date=(timestamp[:10]==full if full else timestamp[8:10]==f'{day:02d}')
                        if (matches_date and value.get('event_time_hhmm')==item['time'] and
                            (item.get('direction') is None or value.get('event_kind')==item['direction'])):
                            candidates.append(e)
                    method='date_time'
            if item.get('day') is not None:
                periods=[e for e in entities if e['type']=='period']
                values={(p['value'].get('year'),p['value'].get('month')) for p in periods}
                if len(values)==1:
                    year,month=next(iter(values))
                    try: inferred=date(year,month,item['day']).isoformat()
                    except (ValueError,TypeError): inferred=None
                    if inferred and (not association.get('date') or association['date']!=inferred):
                        association.update(date=inferred,period_entity_id=periods[0]['id'],date_method='period_and_observed_day')
            if len(candidates)>1: state='AMBIGUOUS'
            elif len(candidates)==1:
                value=candidates[0]['value']; timestamp=str(value.get('event_ts') or '')
                same=(value.get('event_time_hhmm')==item['time'] and
                      (item.get('direction') is None or value.get('event_kind')==item['direction']) and
                      (not item.get('date') or timestamp[:10]==item['date']) and
                      (item.get('day') is None or timestamp[8:10]==f"{item['day']:02d}"))
                state='MATCHED' if same else 'DIFFERENT'
            elif item.get('direction') and (item.get('date') or item.get('day') or association.get('date')):
                state='MISSING'
        result.append({**item,'refined_position':refined,'association':association,'reconciliation':{
            'state':state,'candidate_ids':[e['id'] for e in candidates], 'method':method}})
    # Within each extraction source, two readings cannot silently claim one entity.
    claims=Counter((i.get('extraction_id') or fingerprint(i.get('source')),e) for i in result if i['reconciliation']['state'] in {'MATCHED','DIFFERENT'}
                   for e in i['reconciliation']['candidate_ids'])
    for item in result:
        if any(claims[item.get('extraction_id') or fingerprint(item.get('source')),e]>1 for e in item['reconciliation']['candidate_ids']):
            item['reconciliation']['state']='AMBIGUOUS'
    return result


def revision_proposals(observations, entities):
    targets={e['id']:e for e in entities}
    result=[]
    for item in observations:
        if item.get('type')!='event': continue
        state=item['reconciliation']['state']
        if state not in {'DIFFERENT','MISSING'}: continue
        ids=item['reconciliation']['candidate_ids']
        target=targets.get(ids[0]) if len(ids)==1 else None
        changes={k:item[k] for k in ('time','direction','date') if item.get(k) is not None}
        if not changes.get('date') and item.get('association',{}).get('date') and item.get('day') is not None:
            changes['date']=item['association']['date']
        if target:
            from core.integration.revision_values import event_attributes
            previous=event_attributes(target)
            changes={k:v for k,v in changes.items() if previous[k]!=v}
        elif not changes.get('date') and item.get('association',{}).get('date'):
            changes['date']=item['association']['date']
        if not target and (item.get('point') or item.get('bbox')):
            changes['position']={k:item[k] for k in ('point','bbox') if item.get(k)}
        if not changes: continue
        proposal={'action':'UPDATE' if target else 'CREATE','changes':changes,
                  'observation_ids':[item['observation_id']], 'status':'proposed'}
        if target: proposal.update(target_id=target['id'],expected_entity=fingerprint(target))
        proposal['proposal_id']=fingerprint(proposal)
        result.append(proposal)
    return result
