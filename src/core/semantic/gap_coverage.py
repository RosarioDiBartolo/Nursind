"""Indirect proofs from final AI events. Never mutate events or fabricate calendar entities."""
from collections import Counter, defaultdict

from core.semantic.gap_association import associate, observed, physical_lines, revised_witness, row_calendar
from core.semantic.gap_evidence import final_evidence, independent_proof


def period_witnesses(page, events, accepted, live):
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


def _unique_claims(claims, live):
    for ident, candidates in claims.items():
        keys = {_alias_key(target, gap) for gap, target in candidates}
        if len(candidates) > 1 and (len(keys) != 1 or None in keys):
            continue
        line = candidates[0][1].get('line')
        physical = physical_lines(live[ident])
        if line and physical and line not in physical:
            continue
        yield ident, line, candidates


def indirect_proofs(page, events, accepted, live, proofs):
    """Return methods for covered gaps and add their witnesses before dependency traversal."""
    methods = {}
    if not accepted:
        return methods
    view = page['integration_context']
    targets = view['targets']
    claims = defaultdict(list)
    calendar = []
    unmatched = []
    fallback = {}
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
        elif not ids:
            unmatched.append((gap, target))

    # First collect independent associations, then use established row dates
    # to disambiguate repeated clocks. Never bootstrap from a guessed day.
    for gap, target in unmatched:
        result = revised_witness(view, target, events, accepted) or associate(view, target, events, accepted)
        if result:
            ident, method = result
            fallback[gap['gap_id']] = method
            claims[ident].append((gap, target))
    links = defaultdict(set)
    for ident, line, _ in _unique_claims(claims, live):
        if line:
            links[line].add(ident)
    seeds = set(claims)
    projected = row_calendar(events, links)
    for gap, target in unmatched:
        line = target.get('line')
        if gap['gap_id'] in fallback or line not in links or line not in projected:
            continue
        result = associate(view, target, events, accepted, projected[line])
        if result and result[0] not in seeds:
            ident, method = result
            fallback[gap['gap_id']] = method
            claims[ident].append((gap, target))

    links.clear()
    for ident, line, candidates in _unique_claims(claims, live):
        if line:
            links[line].add(ident)
        for gap, _ in candidates:
            key = gap['gap_id']
            if not proofs.get(key):
                proofs[key] = [ident]
                methods[key] = fallback.get(key, 'unique_ai_clock')
            elif len(candidates) > 1:
                methods[key] = 'same_punch_alias'

    for gap, target in calendar:
        key = gap['gap_id']
        line = target.get('line')
        evidence = target.get('evidence') or {}
        row = view.get('row_dates', {}).get(line) or {}
        mismatch = (row.get('weekday_mismatch') or evidence.get('weekday_mismatch')
                    or evidence.get('reason') == 'error_day_weekday_mismatch')
        if evidence.get('status') == 'conflict' and not mismatch:
            continue
        if gap['type'] == 'unresolved_period':
            ids = period_witnesses(page, events, accepted, live)
            method = 'consistent_ai_month'
        elif gap['type'] == 'unresolved_date' and line in links:
            # Project the association only for the existing date consistency check.
            linked = links[line]
            days = {str(d).zfill(2) for d in (evidence.get('day'), target.get('day')) if d}
            if days and days != {a['date'][-2:] for e, a in events if e['id'] in linked}:
                continue
            virtual = [(dict(e, value=dict(e['value'], source_line_id=line))
                        if e['id'] in linked else e, a) for e, a in events]
            check = page
            method = 'ai_row_date'
            if mismatch:
                if not any(e['id'] in linked and observed(e, a) for e, a in events):
                    continue
                rows = dict(view.get('row_dates', {}))
                rows[line] = dict(row, weekday_mismatch=False)
                check = dict(page, integration_context=dict(view, row_dates=rows))
                target = dict(target, evidence=dict(evidence, weekday_mismatch=False))
                method = 'ai_verified_calendar'
            ids = final_evidence(check, gap, target, virtual, accepted, live)
        else:
            continue
        if ids:
            proofs[key] = ids
            methods[key] = method
    return methods


def add_final_proofs(page, events, accepted, eligible, live, proofs, indirect):
    """Check independent final evidence even outside the AI payload."""
    gaps = page['gaps']
    view = page['integration_context']
    ready = {e['id'] for e, _ in events}
    claimed = {i for g in gaps if g['type'] == 'unresolved_event'
               for i in proofs.get(g['gap_id'], ())}
    additional = {}
    parser = {i for i in ready if live[i]['provenance']['origin'] == 'parser'} - eligible
    for gap in gaps:
        key = gap['gap_id']
        target = view['targets'].get(gap.get('integration_target'))
        if (not target or proofs.get(key) or not gap['reviewable']
                or gap['status'] not in ('OPEN', 'COVERED')):
            continue
        if (gap['type'] == 'unresolved_period' and not target.get('evidence')
                and len({a['date'] for e, a in events if e['id'] in parser}) >= 2):
            ids = period_witnesses(page, events, parser, live)
            if ids:
                additional[key] = ids, 'parser_calendar'
            continue
        result = independent_proof(page, gap, target, events, parser, accepted, live)
        if result:
            additional[key] = result
    uses = Counter(i for ids, method in additional.values() if method != 'parser_calendar' for i in ids)
    for key, (ids, method) in additional.items():
        if method == 'parser_calendar' or (ids[0] not in claimed and uses[ids[0]] == 1):
            proofs[key] = ids
            indirect[key] = method
