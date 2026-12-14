"""Indirect proofs from final AI events. Never mutate events or fabricate calendar entities."""
from collections import defaultdict

from core.semantic.gap_evidence import final_evidence


def _period(page, events, accepted, live):
    if any(e['type'] == 'period' for e in live.values()):
        return []
    dates = {a['date'] for _, a in events}
    dates.update(e['value'].get('date') for e in live.values() if e['type'] == 'date')
    dates.update(row['date'] for row in page['integration_context'].get('row_dates', {}).values()
                 if row.get('date'))
    observed = {o.get('value') for o in (page.get('ai_review') or {}).get('observations', [])
                if o.get('type') == 'period'}
    support = {e['id']: a['date'] for e, a in events if e['id'] in accepted}
    if not support or None in dates or (not observed and len(set(support.values())) < 2):
        return []
    months = {d[:7] for d in dates} | observed
    record = page['page_record']
    if len(months) != 1:
        return []
    year, month = next(iter(months)).split('-')
    if ((record.get('page_year') and str(record['page_year']) != year)
            or (record.get('page_month') and str(record['page_month']).zfill(2) != month)):
        return []
    return sorted(support)


def _alias_key(target, gap):
    evidence = target.get('evidence') or {}
    line = target.get('line')
    clock = target.get('time') or evidence.get('time')
    if not line or not clock:
        return None
    words = tuple((gap.get('anchor') or {}).get('word_indices') or ())
    return line, clock, words or (evidence.get('word_index'), evidence.get('char_start'))


def indirect_proofs(page, events, accepted, live, proofs):
    """Return methods for covered gaps and add their witnesses before dependency traversal."""
    methods = {}
    if not accepted:
        return methods
    view = page['integration_context']
    targets = view['targets']
    claims = defaultdict(list)
    calendar = []
    for gap in page['gaps']:
        key = gap['gap_id']
        target = targets.get(gap.get('integration_target'))
        if not target or not gap['reviewable'] or gap['status'] not in ('OPEN', 'COVERED', 'RESOLVED'):
            continue
        if gap['type'] != 'unresolved_event':
            if not proofs.get(key):
                calendar.append((gap, target))
            continue
        ids = proofs.get(key) or final_evidence(page, gap, target, events, accepted, live, indirect=True)
        if len(ids) == 1 and ids[0] in accepted:
            claims[ids[0]].append((gap, target))

    links = defaultdict(set)
    for ident, candidates in claims.items():
        keys = {_alias_key(target, gap) for gap, target in candidates}
        if len(candidates) > 1 and (len(keys) != 1 or None in keys):
            continue
        line = candidates[0][1].get('line')
        entity = live[ident]
        physical = set(entity['anchor'].get('line_ids', []))
        if entity['value'].get('source_line_id'):
            physical.add(entity['value']['source_line_id'])
        if not line or (physical and line not in physical):
            continue
        links[line].add(ident)
        for gap, _ in candidates:
            key = gap['gap_id']
            if not proofs.get(key):
                proofs[key] = [ident]
                methods[key] = 'unique_ai_clock'
            elif len(candidates) > 1:
                methods[key] = 'same_punch_alias'

    for gap, target in calendar:
        key = gap['gap_id']
        line = target.get('line')
        evidence = target.get('evidence') or {}
        if evidence.get('status') == 'conflict' or evidence.get('weekday_mismatch'):
            continue
        if gap['type'] == 'unresolved_period':
            ids = _period(page, events, accepted, live)
            method = 'consistent_ai_month'
        elif gap['type'] == 'unresolved_date' and line in links:
            # Project the association only for the existing date consistency check.
            linked = links[line]
            days = {str(d).zfill(2) for d in (evidence.get('day'), target.get('day')) if d}
            if days and days != {a['date'][-2:] for e, a in events if e['id'] in linked}:
                continue
            virtual = [(dict(e, value=dict(e['value'], source_line_id=line))
                        if e['id'] in linked else e, a) for e, a in events]
            ids = final_evidence(page, gap, target, virtual, accepted, live)
            method = 'ai_row_date'
        else:
            continue
        if ids:
            proofs[key] = ids
            methods[key] = method
    return methods
