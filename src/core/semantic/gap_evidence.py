"""Find unambiguous final entities for a semantic gap without changing the page."""
from datetime import datetime
import re

from core.semantic.gap_diagnostics import inferred


def direction_inferred(entity):
    """Either AI record can rule out a documentary direction for gap closure."""
    proof = entity.get('ai_evidence') or {}
    return inferred(entity) or (proof.get('direction_method') or {}).get('method') == 'page_alternation'


def _matches(page, gap, target, events, *, indirect=False, semantic=False):
    evidence = target.get('evidence') or {}
    if (evidence.get('status') == 'conflict' or evidence.get('weekday_mismatch')
            or evidence.get('reason') in ('engine_conflict', 'error_day_weekday_mismatch')):
        return []
    text = evidence.get('text') or ''
    dates = set(re.findall(r'\b\d{2}/\d{2}/\d{4}\b', text))
    try:
        dates = {datetime.strptime(d, '%d/%m/%Y').date().isoformat() for d in dates}
    except ValueError:
        return []
    if evidence.get('date'):
        dates.add(evidence['date'])
    clocks = set(re.findall(r'\b\d{2}:\d{2}\b', text))
    clocks.update(t for t in (target.get('time'), evidence.get('time')) if t)
    direction = target.get('direction') or evidence.get('direction')
    line = target.get('line')
    row = page['integration_context'].get('row_dates', {}).get(line) or {}
    if row.get('weekday_mismatch'):
        return []
    if row.get('date'):
        dates.add(row['date'])
    days = {str(d).zfill(2) for d in (row.get('day'), evidence.get('day')) if d}
    if len(dates) > 1 or len(clocks) > 1 or (not line and not semantic):
        return []
    result = []
    for event, attrs in events:
        if (dates and attrs['date'] not in dates) or (days and days != {attrs['date'][-2:]}):
            continue
        same = line and (line == event['value'].get('source_line_id') or line in event['anchor'].get('line_ids', []))
        # Movement lists may print the date on the line immediately before a clock.
        number = evidence.get('line_no')
        adjacent = (page['page_record'].get('parser_id') == 'movement_list' and dates
                    and isinstance(number, int) and line and line.endswith('_l' + str(number))
                    and event['value'].get('source_line_id') == line.rsplit('_l', 1)[0] + '_l' + str(number+1))
        if gap['type'] == 'unresolved_date':
            if same or adjacent:
                result.append(event['id'])
        elif gap['type'] == 'unresolved_event':
            if (direction and attrs['direction'] != direction) or (clocks and attrs['time'] not in clocks):
                continue
            if ((same or adjacent) and (direction or clocks)) or (dates and clocks and direction):
                result.append(event['id'])
            elif indirect and clocks and (direction or days or dates) and (
                    evidence.get('time') or target.get('time') or evidence.get('kind') == 'movement_record'):
                result.append(event['id'])
            elif dates and clocks and not direction and (semantic or evidence.get('kind') in ('movement_record','punch_candidate')):
                # Count every competing final punch before checking the AI decision.
                result.append(event['id'])
    return result


def final_evidence(page, gap, target, events, accepted, live, *, indirect=False):
    kind = gap['type']
    if kind == 'unresolved_period':
        periods = [e for e in live.values() if e['type'] == 'period']
        if len(periods) != 1:
            return []
        period = periods[0]['value']
        try:
            month = datetime(int(period['year']), int(period['month']), 1).strftime('%Y-%m')
        except (KeyError, ValueError, TypeError):
            return []
        dates = [a['date'] for _, a in events] + [
            e['value'].get('date') for e in live.values() if e['type'] == 'date']
        if all(d and d[:7] == month for d in dates):
            return [periods[0]['id']]
        return []
    ids = _matches(page, gap, target, events, indirect=indirect)
    if kind == 'unresolved_event':
        if len(ids) != 1 or ids[0] not in accepted:
            return []
        evidence = target.get('evidence') or {}
        if not (target.get('direction') or evidence.get('direction')):
            if direction_inferred(live[ids[0]]):
                return []
        return ids
    if kind != 'unresolved_date' or not target.get('line'):
        return []
    line = target['line']
    row = page['integration_context'].get('row_dates', {}).get(line) or {}
    evidence = target.get('evidence') or {}
    if row.get('weekday_mismatch') or evidence.get('weekday_mismatch') or evidence.get('status') == 'conflict':
        return []
    rows = {e['id'] for e in live.values() if e['type'] == 'daily_row' and e['value'].get('line') == line}
    dates = {e['id']:e['value'].get('date') for e in live.values() if e['type'] == 'date'
             and (e['parent_id'] in rows or e['value'].get('line_id') == line)}
    linked = {e['id']:a['date'] for e,a in events if e['id'] in ids or e['parent_id'] in rows
              or e['value'].get('source_line_id') == line or line in e['anchor'].get('line_ids', [])}
    values = set(dates.values()) | set(linked.values())
    values.update(d for d in (row.get('date'), evidence.get('date')) if d)
    try:
        values.update(datetime.strptime(d, '%d/%m/%Y').date().isoformat()
                      for d in re.findall(r'\b\d{2}/\d{2}/\d{4}\b', evidence.get('text') or ''))
    except ValueError:
        return []
    if len(values) != 1 or None in values:
        return []
    return sorted(dates) or sorted(linked.keys() & accepted)


def independent_proof(page, gap, target, events, parser, accepted, live):
    """Distinguish extraction from reliability without overriding contrary observations."""
    line = target.get('line')
    row = page['integration_context'].get('row_dates', {}).get(line) or {}
    evidence = target.get('evidence') or {}
    if gap['type'] == 'unresolved_date' and parser:
        ids = final_evidence(page, gap, target, events, parser, live)
        days = {str(d).zfill(2) for d in (row.get('day'), target.get('day'), evidence.get('day')) if d}
        if ids and set(ids) <= parser and (not days or days == {
                a['date'][-2:] for e, a in events if e['id'] in ids}):
            return ids, 'parser_calendar'
    if gap['type'] != 'unresolved_event' or evidence.get('alternatives'):
        return None
    clock = target.get('time') or evidence.get('time')
    date = row.get('date') or evidence.get('date')
    ids = _matches(page, gap, target, events, semantic=bool(date and clock))
    if len(ids) != 1:
        return None
    ident = ids[0]
    event = live[ident]
    attrs = next(a for e, a in events if e['id'] == ident)
    lines = set(event['anchor'].get('line_ids', []))
    if event['value'].get('source_line_id'):
        lines.add(event['value']['source_line_id'])
    if line and lines and line not in lines:
        return None
    if target.get('day') and str(target['day']).zfill(2) != attrs['date'][-2:]:
        return None
    if date and clock and sum(a['date'] == date and a['time'] == clock for _, a in events) != 1:
        return None
    if ident in parser and (line in lines or (date and clock)) and not direction_inferred(event):
        return ids, 'parser_ready'
    if ident in accepted and date and clock and inferred(event):
        method = ((event.get('ai_evidence') or {}).get('direction_method') or {}).get('method')
        if method in (None, 'page_alternation'):
            return ids, 'inferred_ready'
    return None
