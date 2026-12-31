"""Cross-check an entire saved calendar against KEEP rows and independent conflicts."""
from calendar import monthrange
from collections import Counter

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_additions import validate_item
from core.workspace.documentary_supplement_evidence import checked_json, require, _unique


def _cells(calendar, period, prior):
    year, month = map(int, period.split('-'))
    days = {f'{period}-{n:02d}' for n in range(1, monthrange(year, month)[1] + 1)}
    require(set(calendar) == days, 'calendar_days')
    kept, cells = set(), {}
    for day, entries in calendar.items():
        slots = set()
        for cell in entries:
            slot = cell['slot']
            require(slot not in slots, 'calendar_slot')
            slots.add(slot)
            if cell['action'] == 'KEEP':
                ident = cell['event_id']
                old = prior['events'][ident]
                require(ident not in kept and old['date'] == day
                        and cell['visual'] == old['event_kind'] + old['event_time_hhmm'].replace(':', ''),
                        'calendar_prior')
                kept.add(ident)
            else:
                require(cell['action'] == 'CANDIDATE_ONLY', 'calendar_incomplete')
                cells[day, slot] = cell
    require(kept == set(prior['events']), 'calendar_keep')
    return cells


def inventory_events(rows, proofs, prior, *, calendar, conflicts, conflicts_sha256):
    path, (number, _) = rows[0]['proof'][0]
    saved = checked_json(path, proofs[path])
    digest = saved['inventory_sha256']
    inventory = checked_json(calendar, digest)
    disputed = checked_json(conflicts, conflicts_sha256)
    require(disputed['inventory'] == digest
            and disputed['count'] == dict(Counter(x['action'] for x in disputed['items']))
            and not any(x['page'] == number for x in disputed['items']), 'disputed_page')
    page = _unique(p for p in saved['pages'] if p['page'] == number)
    original = _unique(p for p in inventory['pages'] if p['number'] == number)
    counts = page['counts']
    require(saved['lot'] == prior['lot'] == inventory['lot']
            and saved['source_digest'] == inventory['sha256']
            and f"{saved['source_digest']}-{number}" == prior['key']
            and page['ref'] == rows[0]['ref'] and original['period_header_verified'] is True
            and page['aliases'] == [[prior['lot'], page['ref']]]
            and len(page['sources']) == 1 and page['sources'][0][:4] == prior['sources'][0]
            and all(page[k] == original[k] for k in ('ref', 'aliases', 'period', 'sources', 'counts'))
            and counts['potential_complete'] is True
            and counts['unreadable'] == counts['weak_existing'] == counts['midnight'] == 0
            and counts['proposed'] == len(rows) == len(page['events'])
            and counts['existing'] == len(prior['events'])
            and counts['printed'] == len(rows) + len(prior['events']), 'inventory_scope')
    cells = _cells(original['calendar'], page['period'], prior)
    events = []
    for row in rows:
        index = row['proof'][0][1][1]
        require(type(index) is int and 0 <= index < len(rows)
                and row['proof'] == [[path, [number, index]]], 'inventory_locator')
        event = page['events'][index]
        day, time, direction = validate_item(event)
        cell = cells.pop((day, event['slot']), None)
        require(cell is not None and [day, time, direction] == row['new']
                and cell['visual'] == direction + time.replace(':', '')
                and cell['pdf_anchor'] == event['pdf_anchor'], 'inventory_cell')
        events.append(dict(event, candidate_event=fingerprint([digest, number, day, event['slot']]),
                           evidence_sha256=[proofs[path], digest, conflicts_sha256]))
    require(not cells, 'inventory_remainder')
    return events, page['sources'][0][4]
