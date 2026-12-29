"""Public v2 observation admission. No parser target, date or position is required."""
import math
import re
from collections import Counter
from datetime import date

from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import fingerprint
from core.integration.spatial_reconciliation import PDF

SCHEMA = 'nursind.observations.v2'
OPERATION = 'OBSERVE_DOCUMENT'
PAGE_STATES = {'ok', 'partial', 'truncated', 'error', 'skipped'}


def clock(value):
    if not isinstance(value, str) or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00', value):
        raise ValueError('Orario HH:MM non valido')
    return value


def coordinates(value, size):
    if value is None:
        return None
    if (not isinstance(value, list) or len(value) != size or
            any(type(n) not in (int, float) or not math.isfinite(n) or not 0 <= n <= 1 for n in value)):
        raise ValueError('Coordinate normalizzate non valide')
    if size == 4 and not (value[0] < value[2] and value[1] < value[3]):
        raise ValueError('Bounding box vuota')
    return [float(n) for n in value]


def normalize_observation(raw):
    if not isinstance(raw, dict) or set(raw) - {'type','time','direction','day','date','point','bbox','value'}:
        raise ValueError('Attributi osservazione non validi')
    kind = raw.get('type')
    if kind not in {'event', 'period', 'date', 'daily_row'}:
        raise ValueError('Tipo osservazione non supportato')
    point, box = coordinates(raw.get('point'), 2), coordinates(raw.get('bbox'), 4)
    if point and box and not (box[0] <= point[0] <= box[2] and box[1] <= point[1] <= box[3]):
        raise ValueError('Punto e bbox incoerenti')
    day = raw.get('day')
    if day is not None and (type(day) is not int or not 1 <= day <= 31):
        raise ValueError('Giorno non valido')
    full = raw.get('date')
    if full is not None:
        if not isinstance(full, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', full):
            raise ValueError('Data ISO non valida')
        parsed = date.fromisoformat(full)
        if day is not None and parsed.day != day:
            raise ValueError('Giorno e data discordanti')
    direction = raw.get('direction')
    if direction not in (None, 'E', 'U'):
        raise ValueError('Direzione non valida')
    result = dict(type=kind, point=point, bbox=box)
    if kind == 'event':
        if raw.get('value') is not None:
            raise ValueError('value non ammesso per event')
        result.update(time=clock(raw.get('time')), direction=direction, day=day, date=full)
    else:
        if any(raw.get(k) is not None for k in ('time', 'direction', 'date')):
            raise ValueError('Attributi evento su altra osservazione')
        value = raw.get('value')
        if kind == 'period':
            if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}', value):
                raise ValueError('Periodo non valido')
            date.fromisoformat(value + '-01')
        elif kind == 'date':
            if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
                raise ValueError('Data non valida')
            parsed = date.fromisoformat(value)
            if day is not None and parsed.day != day:
                raise ValueError('Data e giorno discordanti')
        elif value is not None or day is None:
            raise ValueError('Riga giornaliera richiede day')
        result.update(value=value, day=day)
    return result


def evaluate_v2(payload, views, history, origin, authorized=None, *, policies=None):
    if (not isinstance(payload, dict) or payload.get('schema') != SCHEMA or
            set(payload) - {'schema','source','pages'} or not isinstance(payload.get('pages'), list)):
        raise ValueError('Contratto osservazioni v2 non valido')
    source = payload.get('source')
    expected_type = 'ai' if origin == 'ai_integration' else 'human'
    if (not isinstance(source, dict) or set(source) - {'type','model','agent','run_id'}
            or source.get('type') != expected_type
            or any(not isinstance(v,str) or not v.strip() or len(v)>1000 for v in source.values())):
        raise ValueError('Provenienza non valida o incompatibile con origine dichiarata')
    known = {i['observation_id'] for i in history if i.get('observation_id')}
    records, pending = [], []
    for number, page in track_progress(enumerate(payload['pages'], 1), total=len(payload['pages']), stage='Osservazioni v2 | pagine'):
        page = page if isinstance(page, dict) else {}
        ref = page.get('page_ref')
        view = views.get(ref) if isinstance(ref,str) else None
        error, code = None, 'INVALID'
        observations = page.get('observations')
        if (set(page) - {'page_ref','revision','source_digest','status','observations','metadata'}
                or not isinstance(page.get('status'),str) or page['status'] not in PAGE_STATES or not isinstance(observations,list)):
            error = 'Struttura o stato pagina non validi'
        elif not view or view['page'].get('source_mismatch') or not page.get('source_digest') or page['source_digest'] != view['page'].get('source_digest'):
            error = 'Identita pagina/PDF non verificabile'
        elif not isinstance(page.get('revision'),str) or not page['revision']:
            error = 'Revisione orchestratore richiesta'
        elif authorized is not None and (ref,page['revision']) not in authorized:
            error, code = 'Pagina fuori perimetro del batch', 'PAGE_NOT_AUTHORIZED'
        elif policies is not None and policies[ref].get('manual_closed'):
            error, code = 'Pagina chiusa alla revisione', 'PAGE_NOT_ALLOWED'
        elif policies is not None and diagnostic_reading(page):
            error, code = 'Lettura diagnostica non importabile', 'PAGE_NOT_ALLOWED'
        elif page['status'] in {'error','skipped'} and observations:
            error = 'Una pagina error/skipped non puo dichiarare osservazioni'
        # A page receipt persists NONE/error/truncated independently of event count.
        rows = [dict(type='page', agent_status=page.get('status'), observation_count=len(observations), metadata=page.get('metadata'))] + (observations or []) if isinstance(observations,list) else [None]
        normalized_identity=[]
        for raw in observations if isinstance(observations,list) else []:
            try: normalized_identity.append(normalize_observation(raw))
            except (TypeError,ValueError): normalized_identity.append(raw)
        extraction=fingerprint([source,ref,page.get('source_digest'),page.get('status'),normalized_identity])
        occurrences = Counter()
        for row_index, raw in enumerate(rows):
            record = dict(proposal={'source':source,'page':{k:v for k,v in page.items() if k != 'observations'},'observation':raw},
                          proposal_id=fingerprint([source,page,raw]), csv_line=number,
                          document=str(ref or '').rpartition('#p')[0], page=str(ref or '').rpartition('#p')[2],page_receipt=row_index==0)
            if error:
                record.update(code=code, reason=error)
            else:
                try:
                    normalized = raw if row_index == 0 and not error else normalize_observation(raw)
                    item = dict(operation=OPERATION, schema=SCHEMA, page_ref=ref, revision=page['revision'],
                                source_digest=page['source_digest'], source=source, extraction_id=extraction, **normalized,
                                source_origin='ai_observation' if expected_type=='ai' else 'human_observation')
                    if item['type'] != 'page':
                        item['spatial_anchor'] = dict(coordinate_space=PDF, source_digest=page['source_digest'],
                            layout_revision=None, boxes=[item['bbox']] if item['bbox'] else [], point=item['point'],
                            method='reported', verification='unverified')
                    signature = fingerprint({k:v for k,v in item.items() if k != 'revision'})
                    occurrence = occurrences[signature]
                    occurrences[signature] += 1
                    item['observation_id'] = fingerprint([signature, occurrence])
                    if row_index:
                        item['input_index']=row_index
                        originals=(page.get('metadata') or {}).get('original_events',[]) if isinstance(page.get('metadata'),dict) else []
                        if len(originals)>=row_index and isinstance(originals[row_index-1],dict):
                            original=originals[row_index-1]
                            item['reported_refinement']={k:v for k,v in original.items() if k.startswith(('localized_','ocr_','localization_'))}
                    record['proposal_id'] = item['observation_id']
                    if item['observation_id'] in known:
                        record.update(code='DUPLICATE',reason='Osservazione gia registrata')
                    else:
                        known.add(item['observation_id']); pending.append(item)
                        record.update(code='ACCEPTED',reason='Osservazione registrabile; nessuna modifica applicata')
                except (ValueError,TypeError) as exc:
                    record.update(code='INVALID',reason=str(exc))
            records.append(record)
    return dict(results=records, counts=dict(Counter(r['code'] for r in records)), schema=SCHEMA, source=source), pending


def diagnostic_reading(page):
    metadata = page.get('metadata')
    return isinstance(metadata, dict) and (metadata.get('diagnostic_only') is True or 'visual_inventory' in metadata)
