"""Page-local completion of unknown directions before observation admission."""
from copy import deepcopy

from core.integration.observation_contract import normalize_observation

POLICY = 'page-alternation-v1'


def complete_page_directions(page):
    """Return a copy; preserve reading order, known directions and raw provenance."""
    result = deepcopy(page)
    if page.get('status') != 'ok':
        return result, 0
    rows = page.get('observations')
    if not isinstance(rows, list):
        raise ValueError('Osservazioni pagina non valide')
    events = []
    for index, row in enumerate(rows):
        normalized = normalize_observation(row)
        if normalized['type'] == 'event':
            events.append((index, normalized['direction']))
    anchor = next((i for i, (_, direction) in enumerate(events) if direction is not None), None)
    expected = 'E' if anchor is None else events[anchor][1]
    if anchor is not None and anchor % 2:
        expected = 'U' if expected == 'E' else 'E'
    inferred = []
    reference = None if anchor is None else events[anchor][0] + 1
    for index, direction in events:
        if direction is None:
            result['observations'][index]['direction'] = expected
            inferred.append(dict(input_index=index + 1, original_direction=None,
                                 direction=expected, anchor_input_index=reference))
            direction = expected
        else:
            reference = index + 1
        expected = 'U' if direction == 'E' else 'E'
    if inferred:
        metadata = result.setdefault('metadata', {})
        if not isinstance(metadata, dict) or 'direction_inference' in metadata:
            raise ValueError('Metadata deduzione direzioni non validi o gia presenti')
        metadata['direction_inference'] = dict(policy=POLICY, events=inferred)
    return result, len(inferred)
