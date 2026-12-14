"""Page-local calendar proofs. Parser rows and materialized events are immutable."""
from collections import Counter, defaultdict
from datetime import date

from core.parsing import calendar_dow
from core.semantic.gap_association import physical_lines
from core.semantic.gap_evidence import direction_inferred


def _projection(page, events, accepted):
    review = page.get('ai_review') or {}
    if review.get('status') != 'ok' or page['quality'].get('state_conflict'):
        return {}
    if any(r['status'] == 'conflicting' for r in page.get('entity_revisions', ())):
        return {}
    periods = {o.get('value') for o in review.get('observations', ()) if o.get('type') == 'period'}
    if len(periods) != 1:
        return {}
    month = periods.pop()
    try:
        start = date.fromisoformat(f'{month}-01')
    except ValueError:
        return {}
    support = {a['date'] for e, a in events if e['id'] in accepted}
    if any(d[:7] != month for d in support):
        return {}
    rows = page['integration_context'].get('row_dates', {})
    days = Counter(str(r.get('day')).zfill(2) for r in rows.values())
    candidates = {}
    votes = 0
    for line, row in rows.items():
        day = str(row.get('day')).zfill(2)
        if days[day] != 1 or not row.get('dow'):
            continue
        votes += 1
        try:
            corrected = start.replace(day=int(day))
        except ValueError:
            continue
        if calendar_dow(corrected) == row['dow']:
            candidates[line] = corrected.isoformat()
    # Sparse or noisy calendars require independent READY dates. Without those
    # dates demand a nearly complete, internally consistent weekday sequence.
    if len(candidates) < 5 or 3 * len(candidates) < 2 * votes:
        return {}
    if len(support.intersection(candidates.values())) < 2 and (
            len(candidates) < 10 or 10 * len(candidates) < 9 * votes):
        return {}
    return {line: full for line, full in candidates.items() if rows[line].get('weekday_mismatch')
            and rows[line].get('date') and rows[line]['date'][:7] != month
            and rows[line]['date'][-2:] == full[-2:]}


def _witness(target, full, by_date, accepted):
    evidence = target.get('evidence') or {}
    clocks = {v for v in (target.get('time'), evidence.get('time')) if v}
    directions = {v for v in (target.get('direction'), evidence.get('direction')) if v}
    if len(clocks) > 1 or len(directions) > 1 or not (clocks or directions):
        return None
    # Expected slots without a clock require exactly one punch of that direction.
    found = [(e, a) for e, a in by_date[full]
             if (a['time'] in clocks if clocks else a['direction'] in directions)]
    if len(found) != 1:
        return None
    event, attrs = found[0]
    if event['id'] not in accepted or (directions and attrs['direction'] not in directions):
        return None
    if direction_inferred(event) and not clocks:
        return None
    if physical_lines(event) and target['line'] not in physical_lines(event):
        return None
    return event['id']


def calendar_proofs(page, events, accepted, live, proofs, methods):
    """Cover only unique, corroborated rows. Keep original targets for auditing."""
    projected = _projection(page, events, accepted)
    if not projected:
        return {}
    view = page['integration_context']
    by_date, rows, claims = defaultdict(list), defaultdict(list), defaultdict(list)
    for event, attrs in events:
        by_date[attrs['date']].append((event, attrs))
        for line in physical_lines(event):
            if projected.get(line) != attrs['date']:
                projected.pop(line, None)
    for entity in live.values():
        if entity['type'] == 'daily_row':
            rows[entity['value'].get('line')].append(entity['id'])
    audit = {}
    claimed = {i for g in page['gaps'] if g['type'] == 'unresolved_event'
               for i in proofs.get(g['gap_id'], ())}
    for gap in page['gaps']:
        key = gap['gap_id']
        target = view['targets'].get(gap.get('integration_target')) or {}
        line = target.get('line')
        if (line not in projected or proofs.get(key) or not gap['reviewable']
                or gap['status'] not in ('OPEN', 'COVERED')):
            continue
        full = projected[line]
        original = view['row_dates'][line]['date']
        evidence = target.get('evidence') or {}
        if (evidence.get('alternatives') or evidence.get('status') == 'conflict'
                or evidence.get('reason') == 'engine_conflict'
                or evidence.get('date') not in (None, original, full)
                or any(str(v).zfill(2) != full[-2:] for v in (target.get('day'), evidence.get('day')) if v)):
            continue
        if gap['type'] == 'unresolved_date':
            ids = sorted(e['id'] for e, _ in by_date[full] if e['id'] in accepted)
            if not ids and len(rows[line]) == 1:
                ids = rows[line]
            if not ids:
                continue
            proofs[key] = ids
            methods[key] = 'ai_calendar_date'
        elif gap['type'] == 'unresolved_event':
            ident = _witness(target, full, by_date, accepted)
            if not ident or ident in claimed:
                continue
            claims[ident].append(key)
        else:
            continue
        audit[key] = dict(original_date=original, effective_date=full, source='ai_period_and_weekday')
    for ident, keys in claims.items():
        if len(keys) == 1:
            proofs[keys[0]] = [ident]
            methods[keys[0]] = 'ai_calendar_event'
    return audit
