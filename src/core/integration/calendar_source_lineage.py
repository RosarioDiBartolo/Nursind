"""Identity continuity for explicitly admitted, fill-only calendar derivations."""
from copy import deepcopy

from core.integration.observation_contract import normalize_observation, evaluate_v2
from core.pipeline.fingerprints import fingerprint

KEY = 'verified_calendar_lineage'


def bind_calendar_lineage(payload, previous, lot):
    """Attach the exact immutable predecessor; the Workspace verifies admission."""
    result = deepcopy(payload)
    if len(result['pages']) != 1:
        raise ValueError('Calendar derivation requires exactly one page')
    ref = result['pages'][0]['page_ref']
    result['pages'][0]['metadata'] = dict(result['pages'][0].get('metadata') or {})
    result['pages'][0]['metadata'][KEY] = {
        'lot': lot, 'source_id': fingerprint([lot, ref, 'ai', previous]),
        'previous': deepcopy(previous),
    }
    predecessor(result['pages'][0], result['source'])
    return result


def predecessor(page, source):
    metadata = page.get('metadata')
    lineage = metadata.get(KEY) if isinstance(metadata, dict) else None
    if lineage is None:
        return None
    if (not isinstance(lineage, dict) or set(lineage) != {'lot', 'source_id', 'previous'}
            or not isinstance(lineage['lot'], str) or not lineage['lot']
            or not isinstance(lineage['source_id'], str)):
        raise ValueError('Invalid calendar lineage')
    old = lineage['previous']
    ref = page['page_ref']
    if (not isinstance(old, dict) or old.get('schema') != 'nursind.observations.v2'
            or old.get('source') != source or not isinstance(old.get('pages'), list)
            or len(old['pages']) != 1 or not isinstance(old['pages'][0], dict)
            or fingerprint([lineage['lot'], ref, 'ai', old]) != lineage['source_id']):
        raise ValueError('Invalid calendar predecessor identity')
    prior = old['pages'][0]
    if any(prior.get(k) != page.get(k) for k in ('page_ref', 'revision', 'source_digest', 'status')):
        raise ValueError('Calendar predecessor page changed')
    if (not isinstance(prior.get('observations'), list)
            or len(prior['observations']) != len(page['observations'])):
        raise ValueError('Calendar derivation cannot add or remove observations')
    changed = False
    for a, b in zip(prior['observations'], page['observations']):
        a, b = normalize_observation(a), normalize_observation(b)
        if a == b:
            continue
        changed = True
        if (a['type'] != 'event' or b['type'] != 'event'
                or any(a[k] != b[k] for k in a if k not in ('day', 'date'))
                or any(a[k] is not None and a[k] != b[k] for k in ('day', 'date'))
                or b['date'] is None):
            raise ValueError('Calendar derivation must only fill missing dates or days')
    if not changed:
        raise ValueError('Empty calendar derivation')
    return lineage


def retain_observation_identity(entries, page, source, views, *, depth=0):
    """Keep immutable IDs of unchanged observations, including chained derivations."""
    lineage = predecessor(page, source)
    if lineage is None:
        return entries
    if depth >= 8:
        raise ValueError('Calendar lineage depth exceeded')
    old = lineage['previous']
    report, original = evaluate_v2(old, views, [], 'ai_integration')
    if any(code != 'ACCEPTED' and count for code, count in report['counts'].items()):
        raise ValueError('Invalid calendar predecessor observations')
    prior = old['pages'][0]
    original = retain_observation_identity(original, prior, source, views, depth=depth+1)
    by_index = {e['input_index']: e for e in original if e.get('input_index')}
    unchanged = {i for i, (a, b) in enumerate(zip(prior['observations'], page['observations']), 1)
                 if normalize_observation(a) == normalize_observation(b)}
    return [by_index[e['input_index']] if e.get('input_index') in unchanged else e for e in entries]
