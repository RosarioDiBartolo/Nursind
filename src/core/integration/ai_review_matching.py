"""Conservative page-local associations and explicitly evidenced calendar recovery."""
from datetime import date

from core.integration.observation_matching import refine_position
from core.integration.revision_values import event_attributes


def manual_period_entity(entities):
    periods = [e for e in entities if e['type'] == 'period' and not e.get('excluded')
               and e['value'].get('source') == 'manual_page_period'
               and e['provenance']['origin'] == 'manual_integration']
    return periods[0] if len(periods) == 1 else None


def event_date(item, entities, periods):
    if item.get('date'):
        return item['date'], 'observed_date'
    if item.get('day') is None:
        return None, 'missing_day'
    method = 'ai_period_and_day'
    manual = manual_period_entity(entities)
    if manual:
        month = f"{manual['value']['year']:04d}-{manual['value']['month']:02d}"
        if periods and periods != {month}:
            return None, 'manual_period_conflict'
        periods = {month}
        method = 'manual_period_and_day'
    if not periods:
        periods = {f"{e['value']['year']:04d}-{e['value']['month']:02d}" for e in entities
                   if e['type'] == 'period' and e['value'].get('year') and e['value'].get('month')}
        method = 'parser_period_and_day'
    if len(periods) != 1:
        return None, 'missing_or_ambiguous_period'
    try:
        return date.fromisoformat(f'{next(iter(periods))}-{item["day"]:02d}').isoformat(), method
    except ValueError:
        return None, 'invalid_calendar_date'


def candidates(item, full, entities, view, *, spatial_only=False):
    available = [e for e in entities if e['type'] == 'event']
    exact = [e for e in available if all(event_attributes(e)[k] == v for k, v in
             dict(time=item['time'], direction=item['direction'], date=full).items())]
    if exact:
        return exact, 'exact'
    temporal = [e for e in available if event_attributes(e)['date'] == full
                and event_attributes(e)['time'] == item['time']]
    if temporal and not spatial_only:
        return temporal, 'date_time'
    calendar = [e for e in available if event_attributes(e)['date']
                and event_attributes(e)['date'][8:10] == full[8:10]
                and event_attributes(e)['time'] == item['time']]
    if calendar and not spatial_only:
        return calendar, 'day_time_period_change'
    refined = refine_position(item, view.get('spatial_context'))
    if not refined:
        return [], 'new_event'
    found = []
    for entity in available:
        anchor = entity['anchor']
        if anchor.get('layout_revision') != refined['layout_revision']:
            continue
        previous = event_attributes(entity)
        # A box on another daily row cannot override a dated event.
        if previous['date'] and previous['date'][8:10] != full[8:10]:
            continue
        if any(strong_overlap(a, b) for a in refined['boxes'] for b in anchor.get('boxes', [])):
            found.append(entity)
    return found, 'position' if found else 'new_event'


def strong_overlap(a, b):
    intersection = max(0, min(a[2], b[2])-max(a[0], b[0])) * max(0, min(a[3], b[3])-max(a[1], b[1]))
    smaller = min((a[2]-a[0])*(a[3]-a[1]), (b[2]-b[0])*(b[3]-b[1]))
    return smaller > 0 and intersection / smaller >= 0.5


def protected(entity):
    return (entity.get('excluded') or entity['provenance']['origin'] != 'parser'
            or bool(entity.get('revision_ids'))
            or any(p.get('origin') == 'manual_integration' for p in entity.get('attribute_provenance', {}).values()))
