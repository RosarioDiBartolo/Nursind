"""Replay a bounded pair of visually attested exits, never infer from OCR alone."""
from collections import Counter
from datetime import date

from core.pipeline.fingerprints import fingerprint
from core.semantic.page_state import functional_state
from core.workspace.documentary_additions import (
    OPERATION, ORIGIN, SCHEMA, _apply_additions, apply_additions, literal, verify,
)
from core.workspace.parser_gap_proofs import _norm, _valid_gap

SPLIT = 'nursind.documentary_split.v2'


def require(condition):
    if not condition:
        raise ValueError('documentary_split_proof_invalid')


def pair(layout, indices, day, direction, time):
    """Two distinct, horizontally adjacent tokens on a single dated line."""
    words = {w['word_index']: w for w in layout['words']}
    require(len(words) == len(layout['words']) and len(indices) == 2)
    sign, clock = (words[i] for i in indices)
    line = sign['line_id']
    row = sorted((w for w in words.values() if w['line_id'] == line), key=lambda w: w['x0'])
    require(line and clock['line_id'] == line and row.index(clock) == row.index(sign) + 1
            and direction in ('E', 'U') and sign['text'] == direction and clock['text'] == time
            and time not in ('00:00', '24:00'))
    days = [w for w in row if w['text'].isdigit() and 1 <= int(w['text']) <= 31]
    require(sum((left['text'], right['text']) == (direction, time)
                for left, right in zip(row, row[1:])) == 1)
    require(len(days) == 1 and int(days[0]['text']) == day.day and days[0]['x1'] <= sign['x0'])
    a, b = _norm(sign, layout), _norm(clock, layout)
    require(0 <= a[0] < a[2] <= b[0] < b[2] <= 1
            and 0 <= max(a[1], b[1]) < min(a[3], b[3]) <= 1
            and b[0] - a[2] < b[2] - b[0])
    return dict(line_id=line, day=days[0]['word_index'], day_line_verified=True,
                clock=indices[1], bbox=b, date=day.isoformat(), time=time, direction=direction), [a, b]


def replay_split(page, rows):
    require(len(rows) == 2)
    prior, addition = rows
    base, packet = prior['payload'], addition['payload']
    verify(base)
    verify(packet)
    require(packet['trial_only'] is True and packet['aliases'] == [[prior['lot'], page['page_ref']]]
            and all(s['lot'] == prior['lot'] and s['id'] == fingerprint(
                [s['lot'], s['ref'], 'history', s['payload']]) for s in rows))
    require(packet['schema'] == SPLIT and packet['operation'] == OPERATION
            and packet['prior'] == [prior['id'], base['digest']]
            and base['schema'] == SCHEMA and len(base['events']) == 6
            and all(s['kind'] == 'history' and s['origin'] == ORIGIN and s['active']
                    and s['ref'] == page['page_ref'] for s in rows))
    before = apply_additions(page, [base])
    require(fingerprint(before) == packet['preimage'] and len(packet['events']) == 2)
    existing = [e for e in before['entities'] if e['type'] == 'event']
    require(len(existing) == 6 and all(not e.get('excluded') for e in existing))
    candidates = [i['candidate_event'] for i in base['events'] + packet['events']]
    require(len(set(candidates)) == 8 and len({i['receipt'] for i in packet['events']}) == 1)
    require(len({i['medium_anchor']['layout_revision'] for i in packet['events']}) == 1
            and len({k for i in packet['events'] for k in i['medium_anchor']['word_indices']}) == 4)
    for item in packet['events']:
        anchor = item['pdf_anchor']
        a, b = anchor['parts']
        medium = item['medium_anchor']
        require(len(medium['line_ids']) == 1 and len(set(medium['word_indices'])) == 2
                and medium['boxes'] == [a, b] and len(item['receipt']) == 64
                and medium['layout_revision'] != page['geometry']['layout_revision']
                and item['visual_image_sha256'] == base['events'][0]['visual_image_sha256'])
        require(item['direction'] == 'U' and item['adjudication_digest'] == packet['visual']
                and item['visual_crop_sha256'] == base['events'][0]['visual_crop_sha256']
                and all(e['adjudication_digest'] == packet['visual'] for e in base['events'])
                and 0 <= a[0] < a[2] <= b[0] < b[2] <= 1
                and 0 <= min(a[1], b[1]) and max(a[1], b[1]) < min(a[3], b[3]) and max(a[3], b[3]) <= 1
                and anchor['bbox'] == [a[0], min(a[1], b[1]), b[2], max(a[3], b[3])])
    result = _apply_additions(before, [packet], schema=SPLIT)
    cover(result, packet)
    result['quality']['functional_state'] = functional_state(result)
    return result


def cover(page, packet):
    ctx = page['integration_context']
    layout = ctx['spatial_context']
    require(fingerprint(layout) == page['geometry']['layout_revision'])
    words = {w['word_index']: w for w in layout['words']}
    events = {e['id']: e for e in page['entities'] if e['type'] == 'event'}
    gaps = {g['gap_id']: g for g in page['gaps']}
    witnesses = {}
    for binding in packet['bindings']:
        event = events[binding['event_id']]
        day, time, direction = literal(event)
        require(not event.get('excluded') and event['provenance']['origin'] == ORIGIN
                and event['value']['pairing_status'] == 'READY' and day[:7] == ctx['period'])
        witness, boxes = pair(layout, binding['indices'], date.fromisoformat(day), direction, time)
        anchor = event['documentary_evidence']['pdf_anchor']
        parts = anchor.get('parts', [anchor['bbox']])
        for old, new in zip(boxes[-len(parts):], parts, strict=True):
            require(max(old[0], new[0]) < min(old[2], new[2])
                    and max(old[1], new[1]) < min(old[3], new[3]))
        witnesses[event['id']] = dict(witness, event_id=event['id'])
    require(Counter(w['direction'] for w in witnesses.values()) == {'E': 1, 'U': 2}
            and len({w['date'] for w in witnesses.values() if w['direction'] == 'U'}) == 2)
    require(len(witnesses) == len(packet['bindings']) == 3
            and {e['documentary_evidence']['candidate_event'] for e in events.values()
                 if e['id'] in witnesses} >= {i['candidate_event'] for i in packet['events']})
    proofs = {p['gap_id']: p for p in packet['proofs']}
    require(len(proofs) == len(packet['proofs']) == 5)
    resolved = []
    for key, proof in proofs.items():
        gap = gaps[key]
        group = [witnesses[k] for k in proof['resolved_by']]
        require(gap['type'] in ('unresolved_date', 'unresolved_event')
                and set(gap['depends_on']) <= proofs.keys()
                and _valid_gap(page, layout, words, events, gap, proof, group, gaps))
        if gap['type'] == 'unresolved_event':
            resolved.extend(proof['resolved_by'])
            parent, = gap['depends_on']
            require(proof['resolved_by'][0] in proofs[parent]['resolved_by'])
    for key, proof in proofs.items():
        if proof['gap_type'] == 'unresolved_date':
            children = sorted(i for child in proofs.values() if key in child['depends_on']
                              for i in child['resolved_by'])
            require(children and children == proof['resolved_by'])
    require(Counter(resolved) == Counter(witnesses.keys()))
    for key, proof in proofs.items():
        gaps[key].update(status='COVERED', resolved_by=proof['resolved_by'],
                         resolution_method=SPLIT, resolution_origin=ORIGIN,
                         documentary_packet=packet['digest'])
