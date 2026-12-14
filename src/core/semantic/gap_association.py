"""Secondary associations on final events, without modifying parser evidence."""
from collections import defaultdict
from datetime import datetime

from core.semantic.gap_diagnostics import CLOCK, DAY
from core.semantic.gap_evidence import direction_inferred


def observed(entity, attrs):
    """Only explicit calendar and direction observations can supersede a conflict."""
    evidence = [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', [])]
    return any(item.get('observed_date') == attrs['date']
               and (item.get('direction_method') or {}).get('method') == 'observed'
               for item in evidence)


def physical_lines(entity):
    lines = set(entity['anchor'].get('line_ids', []))
    if entity['value'].get('source_line_id'):
        lines.add(entity['value']['source_line_id'])
    return lines


def row_calendar(events, links):
    """Keep only lines with a single date across all physical and semantic witnesses."""
    dates = defaultdict(set)
    for entity, attrs in events:
        for line in physical_lines(entity):
            dates[line].add(attrs['date'])
    by_id = {entity['id']: attrs['date'] for entity, attrs in events}
    for line, ids in links.items():
        dates[line].update(by_id[i] for i in ids)
    return {line: next(iter(days)) for line, days in dates.items() if len(days) == 1}


def associate(view, target, events, accepted, projected=None):
    line = target.get('line')
    row = view.get('row_dates', {}).get(line) or {}
    evidence = target.get('evidence') or {}
    text = evidence.get('text') or ''
    dates = {d for d in (row.get('date'), evidence.get('date'), projected) if d}
    try:
        dates.update(datetime.strptime(s, '%d/%m/%Y').date().isoformat() for s in DAY.findall(text))
    except ValueError:
        return None
    if len(dates) > 1:
        return None
    days = {str(d).zfill(2) for d in (row.get('day'), evidence.get('day'), target.get('day')) if d}
    clocks = {t for t in (target.get('time'), evidence.get('time')) if t}
    direction = target.get('direction') or evidence.get('direction')
    alternatives = evidence.get('alternatives') or []
    conflict = (evidence.get('status') == 'conflict' or evidence.get('weekday_mismatch')
                or row.get('weekday_mismatch') or evidence.get('reason') in
                ('engine_conflict', 'error_day_weekday_mismatch') or bool(alternatives))
    if alternatives:
        clocks = {a.get('time') or a.get('event_time_hhmm') for a in alternatives}
    elif not clocks and not target.get('direction') and evidence.get('kind') in (
            'punch_candidate', 'movement_record'):
        clocks = {s.replace('.', ':').replace(',', ':').zfill(5) for s in CLOCK.findall(text)}
    if not dates or None in clocks or (not alternatives and len(clocks) > 1):
        return None
    if not clocks and not (projected and direction and line):
        return None
    matches = []
    for entity, attrs in events:
        if attrs['date'] not in dates or (days and days != {attrs['date'][-2:]}):
            continue
        if clocks and attrs['time'] not in clocks:
            continue
        if not clocks and attrs['direction'] != direction:
            continue
        matches.append((entity, attrs))
    if len(matches) != 1:
        return None
    entity, attrs = matches[0]
    if entity['id'] not in accepted or direction_inferred(entity):
        return None
    if line and physical_lines(entity) and line not in physical_lines(entity):
        return None
    if alternatives and not any((a.get('time') or a.get('event_time_hhmm')) == attrs['time']
            and (a.get('direction') or a.get('event_kind') or attrs['direction']) == attrs['direction']
            for a in alternatives):
        return None
    if direction and direction != attrs['direction']:
        if not line or line not in physical_lines(entity) or not clocks:
            return None
        conflict = True
    if conflict:
        if not clocks or not observed(entity, attrs):
            return None
        method = 'ai_superseded_conflict'
    else:
        method = 'ai_propagated_date' if projected else 'ai_semantic_match'
    return entity['id'], method


def revised_witness(view, target, events, accepted):
    """Match the old value on the original line to the audit trail of an AI edit."""
    line = target.get('line')
    evidence = target.get('evidence') or {}
    row = view.get('row_dates', {}).get(line) or {}
    if not line or evidence.get('alternatives'):
        return None
    clocks = {v for v in (target.get('time'), evidence.get('time')) if v}
    dates = {v for v in (row.get('date'), evidence.get('date')) if v}
    directions = {v for v in (target.get('direction'), evidence.get('direction')) if v}
    if len(clocks) != 1 or len(dates) != 1 or len(directions) != 1:
        return None
    previous = dict(time=clocks.pop(), date=dates.pop(), direction=directions.pop())
    if any(all(attrs[k] == v for k, v in previous.items()) for _, attrs in events):
        return None
    candidates = []
    for entity, attrs in events:
        if line not in physical_lines(entity):
            continue
        changes = {k for k, v in previous.items() if attrs[k] != v}
        provenance = entity.get('attribute_provenance', {})
        if len(changes) != 1:
            continue
        field = next(iter(changes))
        edit = provenance.get(field) or {}
        if (edit.get('origin') == 'ai_integration' and edit.get('previous_value') == previous[field]
                and edit.get('value') == attrs[field]):
            candidates.append((entity, attrs, field))
    if len(candidates) != 1:
        return None
    entity, attrs, field = candidates[0]
    if entity['id'] in accepted and observed(entity, attrs) and not direction_inferred(entity):
        return entity['id'], 'ai_revised_' + field
    return None


