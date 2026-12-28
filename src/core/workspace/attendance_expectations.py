"""Read-only monthly inventory and pairing expectations from Effective pages."""
from calendar import monthrange
from collections import defaultdict
from datetime import date

from core.events.extraction.monthly_header import monthly_title_year_month
from core.events.extraction.parsers.structural_rows import daily_table_header
from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status
from core.workspace.attendance_pairs import assess_pairs


def assess_pages(pages):
    """Never merge unknown people or infer dates from neighbouring events.

    Source employee IDs are grouping keys, not independent identity evidence.
    Unknown identities remain page-local and explicitly indeterminate.
    Monthly missing days are expectations, never new missing-row entities.
    """
    months, people, holds = {}, defaultdict(list), []
    for page in pages:
        ref = page['page_ref']
        record = page.get('page_record', {})
        view = page.get('integration_context') or {}
        person = record.get('source_employee_id')
        scope = str(person) if person else 'unverified:' + ref
        if not person:
            holds.append(dict(ref=ref, reason='identity_unverified'))
        period = view.get('period')
        ready_events = []
        for entity in page.get('entities', []):
            if entity.get('type')!='event':
                continue
            status = event_pairing_status(entity)
            if status=='READY':
                ready_events.append(dict(event_attributes(entity),id=entity['id'],ref=ref))
            elif status!='EXCLUDED':
                holds.append(dict(ref=ref,reason='event_attributes_unresolved',event_id=entity['id']))
        try:
            date.fromisoformat(str(period) + '-01')
        except ValueError:
            holds.append(dict(ref=ref, reason='period_unverified'))
            people[scope].extend(ready_events)
            continue
        layout = view.get('spatial_context') or {}
        printed = set()
        for line in layout.get('lines', []):
            year, month = monthly_title_year_month(line.get('text', ''))
            if year and month:
                printed.add(f'{year:04}-{month:02}')
        conflict = bool(printed and printed != {period})
        if conflict:
            holds.append(dict(ref=ref, reason='period_conflict', periods=sorted(printed)))
        elif not printed:
            holds.append(dict(ref=ref, reason='printed_period_not_confirmed'))
        key = (scope, period)
        node = months.setdefault(key, dict(period=period, refs=[], days={}, formats=set(),
                                          identity_verified=bool(person), period_conflict=False))
        node['refs'].append(ref)
        node['period_conflict'] |= conflict
        parser = str(record.get('parser_id') or view.get('page', {}).get('parser_id', ''))
        has_table = any(daily_table_header(line.get('text','')) for line in layout.get('lines', []))
        node['formats'].add('MOVEMENTS' if 'movement' in parser else 'CALENDAR_EXPECTATION' if has_table else 'UNDETERMINED')
        for row_id, row in (view.get('row_dates') or {}).items():
            raw = row.get('date')
            try:
                day = date.fromisoformat(raw)
            except (TypeError, ValueError):
                holds.append(dict(ref=ref, reason='row_date_unverified', row_id=row_id))
                continue
            if day.strftime('%Y-%m') != period or row.get('weekday_mismatch'):
                holds.append(dict(ref=ref, reason='row_date_conflict', row_id=row_id))
                continue
            node['days'].setdefault(raw, []).append(dict(ref=ref, row_id=row_id))
        for event in ready_events:
            if conflict:
                holds.append(dict(ref=ref, reason='pairing_held_period_conflict', event_id=event['id']))
                continue
            people[scope].append(event)
    result = []
    for (scope, period), node in sorted(months.items()):
        start = date.fromisoformat(period + '-01')
        inventory = []
        for day in range(1, monthrange(start.year, start.month)[1]+1):
            value = date(start.year, start.month, day).isoformat()
            witnesses = node['days'].get(value, [])
            state = ('REPRESENTED' if len(witnesses)==1 else 'MULTIPLE_ROWS' if witnesses
                     else 'NOT_DOCUMENTED' if node['formats']=={'MOVEMENTS'} else 'VERIFY_MISSING_DAY'
                     if 'CALENDAR_EXPECTATION' in node['formats'] else 'UNDETERMINED')
            inventory.append(dict(date=value, status=state, witnesses=witnesses))
        result.append(dict(period=period, refs=node['refs'], days=inventory,
                           identity_verified=node['identity_verified'],
                           period_conflict=node['period_conflict'], formats=sorted(node['formats']),
                           represented=sum(bool(x['witnesses']) for x in inventory),
                           expected=len(inventory), coverage_complete_claimed=False))
    return dict(months=result, pairing=[dict(refs=sorted({e['ref'] for e in events}),
                     identity_verified=not scope.startswith('unverified:'), **assess_pairs(events))
                     for scope, events in sorted(people.items())], holds=holds,
                scope='selected_document_only', boundary_context_complete=False,
                coverage_complete_claimed=False)
