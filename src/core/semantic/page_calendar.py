"""Page-local calendar evidence shared by display and fill-only admission."""
from collections import defaultdict

from core.integration.revision_values import event_attributes


def page_calendar(page):
    """Report known months without inventing a global period from dated punches."""
    view = page['integration_context']
    evidence = defaultdict(lambda: dict(sources=set(), explicit=False))

    def add(month, origin, explicit=False):
        if month:
            item = evidence[month]
            item['sources'].add(origin)
            item['explicit'] |= explicit

    add(view.get('period'), 'parser', True)
    for entity in page['entities']:
        if entity.get('excluded'):
            continue
        value = entity['value']
        kind = entity['type']
        if kind == 'period' and value.get('year') and value.get('month'):
            add(f"{int(value['year']):04d}-{int(value['month']):02d}",
                entity['provenance']['origin'], True)
        elif kind == 'date' and value.get('date'):
            add(value['date'][:7], entity['provenance']['origin'])
        elif kind == 'event':
            full = event_attributes(entity)['date']
            if full:
                origin = entity.get('attribute_provenance', {}).get('date', {}).get('origin')
                add(full[:7], origin or entity['provenance']['origin'])
    for row in view.get('row_dates', {}).values():
        if row.get('date') and not row.get('weekday_mismatch'):
            add(row['date'][:7], 'parser')
    for item in view.get('date_evidence', ()):
        if isinstance(item, dict) and item.get('raw_date'):
            add(item['raw_date'][:7], 'parser')
    for obs in (page.get('ai_review') or {}).get('observations', ()):
        if obs.get('type') == 'period' and obs.get('value'):
            add(obs['value'], 'ai_integration', True)
        elif obs.get('type') == 'date' and obs.get('value'):
            add(obs['value'][:7], 'ai_integration')
        elif obs.get('type') == 'event' and obs.get('date'):
            add(obs['date'][:7], 'ai_integration')
    return [dict(period=month, sources=sorted(item['sources']), explicit=item['explicit'])
            for month, item in sorted(evidence.items())]
