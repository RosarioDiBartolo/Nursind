"""Documentary observations, stored independently of applied interpretations.

JSON observation batches use the existing integration transaction and history.
No observation, including a missing or contradictory reading, changes an event
until an explicit revision is accepted.
"""
import math
import re
from collections import Counter
from datetime import date
from dataclasses import asdict

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import Anchors
from core.integration.spatial_reconciliation import LAYOUT, PDF, spatial_reconciler
from core.pipeline.completion import track_progress

SCHEMA = 'nursind.observations.v1'
OPERATION = 'OBSERVE_EVENT'


def is_observation(item):
    return item.get('operation') in {OPERATION, 'OBSERVE_DOCUMENT'}


def _coordinates(value, size):
    if (not isinstance(value, list) or len(value) != size or
            any(type(n) not in (int, float) or not math.isfinite(n)
                or not 0 <= n <= 1 for n in value)):
        raise ValueError('Coordinate normalizzate non valide')
    if size == 4 and not (value[0] < value[2] and value[1] < value[3]):
        raise ValueError('Bounding box vuota')
    return value


def prepare_observation(raw, view, origin):
    if not isinstance(raw, dict):
        raise ValueError('Osservazione non valida')
    allowed = {'page_ref', 'revision', 'time', 'direction', 'date', 'daily_row_id',
               'spatial_anchor', 'model', 'evidence'}
    if set(raw) - allowed:
        raise ValueError('Campi non riconosciuti')
    page = view['page']
    if (raw.get('page_ref') != page['page_ref'] or raw.get('revision') != view['revision']
            or page.get('source_mismatch') or not page.get('source_digest')):
        raise ValueError('Revisione o identità del PDF non verificabile')
    clock, direction = raw.get('time'), raw.get('direction')
    if not isinstance(clock, str) or not re.fullmatch(r'(?:(?:[01]\d|2[0-3]):[0-5]\d|24:00)', clock):
        raise ValueError('Ora non valida')
    if direction not in ('E', 'U'):
        raise ValueError('Direzione non valida')
    day = raw.get('date')
    if day is not None and (not isinstance(day, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', day)
                            or date.fromisoformat(day).isoformat() != day):
        raise ValueError('Data non valida')
    row_id = raw.get('daily_row_id')
    if row_id is not None:
        from core.semantic.models import entity_id
        valid_rows = {entity_id(page['page_ref'], 'daily_row', e.get('line_id') or
                     e.get('source_line_id') or ('line:' + str(e.get('line_no') or e.get('source_line_no') or '')))
                      for e in view.get('daily_rows', [])}
        valid_rows.update(entity_id(page['page_ref'], 'daily_row', line)
                          for line in view.get('row_refs', {}).values())
        if row_id not in valid_rows:
            raise ValueError('Riga giornaliera sconosciuta')
    spatial = raw.get('spatial_anchor')
    if not isinstance(spatial, dict) or set(spatial) - {'coordinate_space','bbox','point','word_indices'}:
        raise ValueError('Ancoraggio esplicito richiesto')
    space = spatial.get('coordinate_space')
    if space not in (LAYOUT, PDF):
        raise ValueError('Sistema di coordinate non supportato')
    kinds = [k for k in ('bbox','point','word_indices') if spatial.get(k) is not None]
    if len(kinds) != 1:
        raise ValueError('Specificare un solo ancoraggio')
    key = kinds[0]
    anchors = Anchors(view.get('spatial_context') or {})
    if space == LAYOUT and not anchors.geom['layout_revision']:
        raise ValueError('Layout non verificabile: usare coordinate PDF')
    result = {'coordinate_space': space, 'source_digest': page['source_digest'],
              'layout_revision': anchors.geom['layout_revision'] if space == LAYOUT else None}
    if key == 'word_indices':
        indices = spatial[key]
        if (space != LAYOUT or not isinstance(indices, list) or not indices or
                any(type(i) is not int or i not in anchors.words for i in indices)):
            raise ValueError('Token non verificabili')
        anchor = asdict(anchors.locate({'word_indices': indices}))
        if not anchor['boxes']:
            raise ValueError('Token senza geometria')
        result.update(anchor)
    elif key == 'bbox':
        result['boxes'] = [_coordinates(spatial[key], 4)]
    else:
        result['point'] = _coordinates(spatial[key], 2)
    model, evidence = raw.get('model'), raw.get('evidence')
    for value in (model, evidence):
        if value is not None and (not isinstance(value, str) or len(value) > 4000):
            raise ValueError('Metadati osservazione non validi')
    item = {'operation': OPERATION, 'page_ref': page['page_ref'], 'revision': view['revision'],
            'source_digest': page['source_digest'], 'time': clock, 'direction': direction,
            'date': day, 'daily_row_id': row_id, 'spatial_anchor': result,
            'source_origin': 'ai_observation' if origin == 'ai_integration' else 'human_observation',
            'model': model, 'evidence': evidence}
    item['observation_id'] = fingerprint(item)
    return item


def evaluate_observations(payload, views, history, origin, authorized=None, *, policies):
    if (not isinstance(payload, dict) or payload.get('schema') != SCHEMA or
            not isinstance(payload.get('observations'), list)):
        raise ValueError('Contratto osservazioni non valido')
    known = {i['observation_id'] for i in history if is_observation(i)}
    records, pending = [], []
    for n, raw in enumerate(payload['observations'], 1):
        proposal = raw if isinstance(raw, dict) else {}
        ref = proposal.get('page_ref')
        record = {'proposal': proposal, 'proposal_id': fingerprint(raw), 'csv_line': n,
                  'document': ref.rpartition('#p')[0] if isinstance(ref,str) else '',
                  'page': ref.rpartition('#p')[2] if isinstance(ref,str) else ''}
        try:
            if not isinstance(ref, str) or ref not in views:
                raise ValueError('Pagina non presente nel lotto')
            if not policies[ref]['can_review']:
                record.update(code='PAGE_NOT_ALLOWED', reason='Pagina chiusa alla revisione')
            elif authorized is not None and (ref, proposal.get('revision')) not in authorized:
                record.update(code='PAGE_NOT_AUTHORIZED', reason='Pagina o revisione non assegnata')
            else:
                item = prepare_observation(raw, views[ref], origin)
                record['proposal_id'] = item['observation_id']
                if item['observation_id'] in known:
                    record.update(code='DUPLICATE', reason='Osservazione già registrata')
                else:
                    known.add(item['observation_id'])
                    pending.append(item)
                    record.update(code='ACCEPTED', reason='Osservazione registrabile; nessuna revisione applicata')
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            record.update(code='INVALID', reason=str(exc))
        records.append(record)
    return {'results': records, 'counts': dict(Counter(r['code'] for r in records))}, pending


def reconcile_observations(views, history):
    entries = []
    assess = spatial_reconciler(views)
    for item in track_progress(history, total=len(history), stage='Osservazioni | riconciliazione storico'):
        if not is_observation(item):
            continue
        position = assess(item)
        valid = (position['source_status'] == 'VERIFIED' and (position['spatial_status'] == 'VALID'
                 or item.get('schema') == 'nursind.observations.v2' and position['spatial_status'] == 'UNANCHORED'))
        entries.append({**item, **position, 'status': 'pending' if valid else 'conflicting',
                        'semantic_status': 'review_required' if position['context_changed'] else 'pending',
                        'conflict_reasons': [] if valid else [position['spatial_status']]})
    return entries


def candidate_matches(observation, entities):
    """Spatial candidates only. Ambiguity and non-observation are never deletions."""
    if observation['status'] != 'pending':
        return {'state': 'STALE', 'candidate_ids': []}
    anchor = observation['spatial_anchor']
    if anchor['coordinate_space'] != LAYOUT:
        return {'state': 'REVIEW_COORDINATES', 'candidate_ids': []}
    if observation.get('semantic_status') == 'review_required':
        return {'state': 'REVIEW_CONTEXT', 'candidate_ids': []}
    def overlaps(a, b):
        return min(a[2], b[2]) > max(a[0], b[0]) and min(a[3], b[3]) > max(a[1], b[1])
    candidates = []
    for entity in entities:
        if entity['type'] != 'event':
            continue
        other = entity['anchor']
        if other.get('layout_revision') != anchor['layout_revision']:
            continue
        boxes = other.get('boxes') or []
        point = anchor.get('point')
        if (set(anchor.get('word_indices') or []) & set(other.get('word_indices') or []) or
                any(overlaps(a,b) for a in anchor.get('boxes', []) for b in boxes) or
                point and any(b[0] <= point[0] <= b[2] and b[1] <= point[1] <= b[3] for b in boxes)):
            candidates.append(entity)
    ids = sorted(e['id'] for e in candidates)
    if len(candidates) != 1:
        return {'state': 'AMBIGUOUS' if candidates else 'UNMATCHED', 'candidate_ids': ids}
    value = candidates[0]['value']
    same = (value.get('event_time_hhmm') == observation['time'] and
            value.get('event_kind') == observation['direction'] and
            (observation['date'] is None or value.get('date') == observation['date'] or
             str(value.get('event_ts') or '')[:10] == observation['date']))
    return {'state': 'MATCHED' if same else 'POSSIBLE_CORRECTION', 'candidate_ids': ids}
