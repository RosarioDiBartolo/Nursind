"""Replay sealed documentary additions without changing Parsed or prior entities."""
from copy import deepcopy
from datetime import datetime
import math

from core.pipeline.fingerprints import fingerprint
from core.semantic.models import SpatialAnchor, entity_id
from core.semantic.page_state import functional_state
from dataclasses import asdict

OPERATION = 'VERIFIED_DOCUMENTARY_ADDITIONS'
ORIGIN = 'documentary_verified'
SCHEMA = 'nursind.documentary_additions.v1'


def sealed(value):
    return dict(value, digest=fingerprint(value))


def verify(value):
    if not isinstance(value, dict) or value.get('digest') != fingerprint({k:v for k,v in value.items() if k != 'digest'}):
        raise ValueError('documentary_seal_invalid')


def literal(entity):
    from core.integration.revision_values import event_attributes
    attrs = event_attributes(entity)
    return tuple(attrs[k] for k in ('date','time','direction'))


def validate_item(item):
    stamp = datetime.strptime(item['timestamp'], '%Y-%m-%d %H:%M:%S')
    if stamp.strftime('%Y-%m-%d %H:%M:%S') != item['timestamp'] or stamp.second or item['direction'] not in ('E','U'):
        raise ValueError('documentary_event_invalid')
    anchor = item['pdf_anchor']
    if (anchor.get('coordinate_space') != 'pdf_rendered_normalized_top_left'
            or type(anchor.get('page')) is not int or anchor['page'] < 1
            or len(anchor.get('source_digest','')) != 64):
        raise ValueError('documentary_pdf_identity_invalid')
    box = anchor.get('bbox',[])
    if (len(box) != 4 or any(type(v) not in (int,float) or not math.isfinite(v) for v in box)
            or not 0 <= box[0] < box[2] <= 1 or not 0 <= box[1] < box[3] <= 1):
        raise ValueError('documentary_pdf_box_invalid')
    return item['timestamp'][:10],item['timestamp'][11:16],item['direction']


def apply_additions(page, payloads):
    return _apply_additions(page, payloads, SCHEMA)


def _apply_additions(page, payloads, schema):
    """Pure, fail-closed replay. Anchors are PDF-bound, never old OCR indices."""
    if not payloads:
        return page
    result = deepcopy(page)
    known = {literal(e) for e in result['entities'] if e['type']=='event'}
    identifiers = {e['id'] for e in result['entities']}
    record = page['page_record']
    for payload in payloads:
        verify(payload)
        if (payload.get('operation') != OPERATION or payload.get('schema') != schema
                or payload['ref'] != page['page_ref'] or payload['source_digest'] != record.get('source_digest')
                or payload['page'] != int(record['page_no']) or record.get('source_mismatch')):
            raise ValueError('documentary_page_binding_changed')
        for item in payload['events']:
            key = validate_item(item)
            if item['pdf_anchor']['source_digest'] != payload['source_digest'] or item['pdf_anchor']['page'] != payload['page']:
                raise ValueError('documentary_event_binding_changed')
            ident = entity_id(page['page_ref'],'event',[schema,item])
            if key in known or ident in identifiers:
                raise ValueError('documentary_duplicate_event')
            known.add(key); identifiers.add(ident)
            value = {k:record.get(k) for k in ('source_doc_json','source_file_id','source_file_name',
                     'source_employee','source_drive_path','source_file_link')}
            value.update(source_page_no=payload['page'],event_id=ident,source_event_ref=ident,
                source_origin=ORIGIN,parser_id=ORIGIN,event_ts=item['timestamp'],date=key[0],
                event_time_hhmm=key[1],event_kind=key[2],daily_row_id=None,event_raw=key[1],
                extraction_status='RESOLVED',pairing_status='READY')
            result['entities'].append(dict(id=ident,type='event',page_ref=page['page_ref'],parent_id=page['page_ref'],
                value=value,anchor=asdict(SpatialAnchor()),
                provenance=dict(origin=ORIGIN,integration_id=payload['digest']),
                documentary_evidence=deepcopy(item),
                observed_position=dict(bbox=item['pdf_anchor']['bbox'])))
    result['page_record']['events_extracted'] = sum(e['type']=='event' and not e.get('excluded') for e in result['entities'])
    result['quality']['functional_state'] = functional_state(result)
    return result
