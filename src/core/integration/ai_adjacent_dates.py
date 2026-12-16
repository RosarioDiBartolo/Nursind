"""Infer a missing day only from bounded, ordered documentary movements.

This is not a shift-pairing rule. Dates are deduced from a unique chronological
interval, never from a typical shift duration. The original observation stays
unchanged and inferred dates are not fed back as witnesses.
"""
from datetime import date, timedelta

from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status


def _eligible(page):
    return (page['page_record'].get('parser_id') == 'movement_list'
            and not page['page_record'].get('source_mismatch')
            and not (page.get('geometry') or {}).get('rotation_ccw'))


def _events(entries):
    return [item for item in entries if item['type'] == 'event']


def _inferred_directions(original):
    return {i['input_index'] for i in
            ((original.get('metadata') or {}).get('direction_inference') or {}).get('events', ())}


def _ordered(events):
    # The AI order must agree with physical reading order. Never jump over an
    # unpositioned movement or across overlapping/multi-column rows.
    return bool(events and all(i.get('bbox') for i in events) and all(
        a['bbox'][3] <= b['bbox'][1] for a, b in zip(events, events[1:])))


def _chronological(events):
    dated = [(i['date'], i['time']) for i in events if i.get('date')]
    return all(a <= b for a, b in zip(dated, dated[1:]))


def _observed(item, page, original):
    if (not item.get('date') or item.get('direction') not in ('E', 'U')
            or item['input_index'] in _inferred_directions(original)
            or item['time'] == '24:00'):
        return None
    return dict(page_ref=page['page_ref'], date=item['date'], time=item['time'],
                direction=item['direction'], bbox=item['bbox'],
                observation_id=item['observation_id'], input_index=item['input_index'])


def _same_source(current, other, offset):
    if not other or not _eligible(other):
        return False
    a, b = current['page_record'], other['page_record']
    try:
        if int(b['page_no']) != int(a['page_no']) + offset:
            return False
    except (KeyError, TypeError, ValueError):
        return False
    if not a.get('source_doc_json') or a['source_doc_json'] != b.get('source_doc_json'):
        return False
    return all(not (a.get(k) and b.get(k)) or a[k] == b[k]
               for k in ('source_file_id', 'source_employee'))


def _boundary(current, other, offset, entries_by_page, originals):
    if not _same_source(current, other, offset):
        return None
    ref = other['page_ref']
    original = originals.get(ref)
    if original is not None:
        if original['status'] != 'ok':
            return None
        events = _events(entries_by_page.get(ref, ()))
        if not _ordered(events) or not _chronological(events):
            return None
        witness = _observed(events[-1 if offset < 0 else 0], other, original)
    else:
        witnesses = []
        for entity in other['entities']:
            if entity['type'] != 'event' or entity.get('excluded'):
                continue
            if event_pairing_status(entity) != 'READY':
                return None
            attrs = event_attributes(entity)
            boxes = entity['anchor'].get('boxes') or []
            if not boxes or attrs['time'] == '24:00' or attrs['direction'] not in ('E', 'U'):
                return None
            box = [min(b[0] for b in boxes), min(b[1] for b in boxes),
                   max(b[2] for b in boxes), max(b[3] for b in boxes)]
            witnesses.append(dict(page_ref=ref, date=attrs['date'], time=attrs['time'],
                                  direction=attrs['direction'], bbox=box, entity_id=entity['id']))
        witnesses.sort(key=lambda i: i['bbox'][1])
        if not _ordered(witnesses) or not all(i['date'] for i in witnesses):
            return None
        if any((a['date'], a['time']) > (b['date'], b['time']) for a, b in zip(witnesses, witnesses[1:])):
            return None
        witness = witnesses[-1 if offset < 0 else 0]
    if not witness:
        return None
    if offset < 0 and witness['bbox'][1] <= .8:
        return None
    if offset > 0 and witness['bbox'][3] >= .1:
        return None
    return witness


def adjacent_dates(page, entries, original, previous, following, entries_by_page, originals):
    """Return observation-index -> (date, method, proof) using original inputs."""
    if original['status'] != 'ok' or not _eligible(page):
        return {}
    events = _events(entries)
    if not _ordered(events) or not _chronological(events):
        return {}
    inferred_directions = _inferred_directions(original)
    result = {}
    for i, item in enumerate(events):
        if (item.get('date') or item.get('day') is not None
                or item.get('direction') not in ('E', 'U')
                or item['input_index'] in inferred_directions or item['time'] == '24:00'):
            continue
        # At most one missing movement between two immediate witnesses.
        left = _observed(events[i-1], page, original) if i else None
        right = _observed(events[i+1], page, original) if i+1 < len(events) else None
        cross_page = False
        if i == 0 and right and item['direction'] == 'U' and item['bbox'][1] <= .1:
            left = _boundary(page, previous, -1, entries_by_page, originals)
            cross_page = True
            if not left or left['direction'] != 'E' or right['direction'] != 'E':
                continue
        elif i == len(events)-1 and left and item['direction'] == 'E' and item['bbox'][3] >= .8:
            right = _boundary(page, following, 1, entries_by_page, originals)
            cross_page = True
            if not right or left['direction'] != 'U' or right['direction'] != 'U':
                continue
        if not left or not right:
            continue
        first, last = date.fromisoformat(left['date']), date.fromisoformat(right['date'])
        if (last-first).days not in (0, 1):
            continue
        choices = [first] if first == last else [first, first+timedelta(days=1)]
        compatible = [d.isoformat() for d in choices if
                      (left['date'], left['time']) < (d.isoformat(), item['time']) <
                      (right['date'], right['time'])]
        if len(compatible) != 1:
            continue
        full = compatible[0]
        # An inferred date must never create a second instance of a punch
        # already present on a neighboring source page.
        duplicate = False
        for other, offset in ((previous, -1), (following, 1)):
            if not _same_source(page, other, offset):
                continue
            for e in other['entities']:
                if e['type'] == 'event' and event_pairing_status(e) == 'READY':
                    attrs = event_attributes(e)
                    if (attrs['date'], attrs['time'], attrs['direction']) == (full, item['time'], item['direction']):
                        duplicate = True
            for o in _events(entries_by_page.get(other['page_ref'], ())):
                if (o.get('date'), o['time'], o.get('direction')) == (full, item['time'], item['direction']):
                    duplicate = True
        if duplicate:
            continue
        method = 'adjacent_page_movements' if cross_page else 'adjacent_movements'
        result[item['input_index']] = (full, method, dict(previous=left, following=right))
    return result
