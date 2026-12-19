"""Operational impact of residuals, also usable on historical classifications."""
from datetime import datetime

from core.integration.revision_values import event_attributes
from core.semantic.gap_diagnostics import DAY, _day
from core.semantic.models import event_pairing_status


def date_cause(row, evidence):
    if row.get('weekday_mismatch') or evidence.get('weekday_mismatch') or (
            evidence.get('reason') == 'error_day_weekday_mismatch'):
        return 'weekday_mismatch'
    try:
        for value in DAY.findall(evidence.get('text') or ''):
            datetime.strptime(value, '%d/%m/%Y')
    except ValueError:
        return 'invalid_date'
    return 'discordant_dates' if _day(evidence, row)[1] else 'clock_other_day'


def impacts(page, opened):
    view = page['integration_context']
    events = {e['id']: e for e in page['entities'] if e['type'] == 'event' and not e.get('excluded')}
    incomplete = [event_attributes(e) for e in events.values() if event_pairing_status(e) != 'READY']
    result = {}
    for gap in page['gaps']:
        key = gap['gap_id']
        if key not in opened:
            continue
        category, _, ref = opened[key]
        target = view['targets'].get(gap.get('integration_target')) or {}
        evidence = target.get('evidence') or {}
        row = view.get('row_dates', {}).get(target.get('line')) or {}
        cause = date_cause(row, evidence) if category == 'DATE_CONFLICT' else None
        day, conflict = _day(evidence, row)
        clock = evidence.get('time') or target.get('time')
        if gap['type'] in {'page_review','ocr_quality','technical_blocker','revision_conflict','historical_conflict','ai_review','manual_review','incomplete_event'}:
            impact = 'page'
        elif gap['type'] != 'unresolved_event':
            impact = 'calendar'
        elif ref in events:
            event = events[ref]
            ai = event.get('provenance', {}).get('origin') == 'ai_integration' or any(
                a.get('origin') == 'ai_integration' for a in event.get('attribute_provenance', {}).values())
            impact = 'ready_ai' if ai else 'ready_parser' if (
                event.get('provenance', {}).get('origin') == 'parser') else 'ready_other'
        elif category == 'EXPECTED_EVENT':
            impact = 'no_punch_evidence'
        elif day and clock and not conflict and any(
                a.get('date') == day and a.get('time') == clock for a in incomplete):
            impact = 'not_ready'
        elif category == 'DIRECTION_CONFLICT':
            impact = 'discordant_attributes'
        elif category == 'MISSING_EVENT':
            impact = 'missing'
        else:
            impact = 'indeterminate'
        result[key] = (impact, cause)
    return result
