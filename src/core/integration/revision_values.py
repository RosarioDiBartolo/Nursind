"""Event attribute normalization and provenance for internal revision materialization."""
from copy import deepcopy
from datetime import date, timedelta

from core.integration.observation_contract import clock, coordinates
from core.integration.validation import event_minute
from core.parsing import calendar_dow
from core.semantic.models import SpatialAnchor, entity_id
from core.integration.observation_matching import refine_position
from dataclasses import asdict

ATTRIBUTES = {'time','direction','date','position','row_id'}
RANK = {'parser':0,'documentary_verified':0,'ai_integration':1,'manual_integration':2}


def event_attributes(entity):
    value=entity['value']; timestamp=value.get('event_ts')
    full=value.get('date') or (str(timestamp)[:10] if timestamp else None)
    if full and value.get('event_time_hhmm')=='24:00' and not value.get('date'):
        full=(date.fromisoformat(full)-timedelta(days=1)).isoformat()
    return dict(time=value.get('event_time_hhmm'), direction=value.get('event_kind'), date=full,
                position=(entity.get('observed_position') if 'observed_position' in entity else
                          {'layout_anchor':entity['anchor']} if entity['anchor'].get('boxes') or entity['anchor'].get('point') else None))


def validate_changes(changes):
    if not isinstance(changes,dict) or not changes or set(changes)-ATTRIBUTES:
        raise ValueError('Attributi revisione non supportati')
    if 'time' in changes: clock(changes['time'])
    if 'direction' in changes and changes['direction'] not in (None,'E','U'):
        raise ValueError('Direzione non valida')
    if 'row_id' in changes and changes['row_id'] is not None and (not isinstance(changes['row_id'],str) or not changes['row_id']):
        raise ValueError('Riga non valida')
    if changes.get('date') is not None:
        value=changes['date']
        if not isinstance(value,str) or len(value)!=10 or date.fromisoformat(value).isoformat()!=value:
            raise ValueError('Data non valida')
    position=changes.get('position')
    if position is not None:
        if not isinstance(position,dict) or set(position)-{'point','bbox'}:
            raise ValueError('Posizione non valida')
        point,box=coordinates(position.get('point'),2),coordinates(position.get('bbox'),4)
        if not point and not box: raise ValueError('Posizione vuota')
        if point and box and not (box[0]<=point[0]<=box[2] and box[1]<=point[1]<=box[3]):
            raise ValueError('Punto e bbox incoerenti')
    return changes


def revise_event(entity, revision, view):
    result=deepcopy(entity); previous=event_attributes(entity)
    result.setdefault('base_value',deepcopy(entity['value']))
    changes=revision.get('changes',{})
    if 'row_id' in changes:previous['row_id']=entity['value'].get('daily_row_id')
    attrs={**previous,**changes}
    provenance=result.setdefault('attribute_provenance',{
        k:{'origin':entity['provenance']['origin'] if previous[k] is not None else 'unknown', 'base_provenance':entity['provenance']}
        for k in previous})
    for key,value in changes.items():
        provenance[key]={'origin':revision.get('attribute_sources',{}).get(key,{}).get('origin',revision['source_origin']),'revision_id':revision['revision_id'],
                         'observation_ids':revision.get('observation_ids',[]),
                         'attribute_source':revision.get('attribute_sources',{}).get(key),
                         'previous_value':previous[key], 'value':value,
                         'reason':revision['reason'], 'accepted_at':revision.get('accepted_at')}
    value=result['value']
    value.update(event_time_hhmm=attrs['time'],event_kind=attrs['direction'],date=attrs['date'])
    value['event_ts']=(event_minute(dict(time=attrs['time'],date=attrs['date']))+':00'
                       if attrs['time'] and attrs['date'] else None)
    value['dow']=calendar_dow(date.fromisoformat(value['event_ts'][:10])) if value['event_ts'] else None
    if 'date' in changes and attrs['date'] != previous['date']:
        result['parent_id']=entity['page_ref']; value['daily_row_id']=None
    if 'row_id' in changes:
        result['parent_id']=attrs['row_id'] or entity['page_ref'];value['daily_row_id']=attrs['row_id']
    value['extraction_status']='RESOLVED' if attrs['time'] and attrs['direction'] else 'UNRESOLVED'
    value['pairing_status']=('UNRESOLVED_EXTRACTION' if value['extraction_status']!='RESOLVED' else
                             'READY' if value['event_ts'] else 'UNRESOLVED_DATE')
    if 'position' in changes:
        result['observed_position']=changes['position']
        result['anchor']=asdict(SpatialAnchor())
        if changes['position']:
            position=changes['position']
            saved={'coordinate_space':'pdf_rendered_normalized_top_left',
                   'point':position.get('point'), 'boxes':[position['bbox']] if position.get('bbox') else []}
            refined=refine_position({'spatial_anchor':saved},view.get('spatial_context'))
            if refined:
                result['anchor']=asdict(SpatialAnchor(refined['layout_revision'], boxes=tuple(refined['boxes']),
                    point=refined['point'],word_indices=tuple(refined['word_indices']),method=refined['method']))
    result.setdefault('revision_ids',[]).append(revision['revision_id'])
    return result


def create_event(revision, page, view):
    ref=page['page_ref']; identity=revision['revision_id']
    source=page['page_record']
    value={k:source.get(k) for k in ('source_doc_json','source_file_id','source_file_name','source_employee',
                                    'source_drive_path','source_file_link')}
    value.update(event_id=f'{ref}:revision:{identity}',source_event_ref=f'{ref}:revision:{identity}',
                 source_page_no=source['page_no'],source_origin=revision['source_origin'],
                 parser_id=revision['source_origin'],event_time_hhmm=None,event_kind=None,event_ts=None,
                 daily_row_id=None,event_raw=revision['changes']['time'])
    entity=dict(id=entity_id(ref,'event',['revision',identity]),type='event',page_ref=ref,parent_id=ref,
                value=value,provenance={'origin':revision['source_origin'],'integration_id':identity},
                anchor=asdict(SpatialAnchor()))
    return revise_event(entity,revision,view)
