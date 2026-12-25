"""Classify residual evidence without creating punches or rewriting gap status."""
from collections import Counter, defaultdict
from datetime import datetime
import re

from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status
from core.semantic.issue_priorities import gap_priority, residual_gap_priority
from core.semantic.page_state import PENDING

CLOCK = re.compile(r'(?<!\d)(?:[01]?\d|2[0-4])[:.,][0-5]\d(?!\d)')
DAY = re.compile(r'\b\d{2}/\d{2}/\d{4}\b')


def inferred(entity):
    evidence = (entity.get('attribute_provenance', {}).get('direction') or {}).get('ai_evidence')
    if not evidence and 'direction' not in entity.get('attribute_provenance', {}):
        evidence = entity.get('ai_evidence')
    return ((evidence or {}).get('direction_method') or {}).get('method') == 'page_alternation'


def _day(evidence, row):
    dates = {d for d in (row.get('date'), evidence.get('date')) if d}
    try:
        dates.update(datetime.strptime(s, '%d/%m/%Y').date().isoformat()
                     for s in DAY.findall(evidence.get('text') or ''))
    except ValueError:
        return None, True
    return next(iter(dates), None), len(dates) > 1


def _event(target, row, by_time):
    evidence = target.get('evidence') or {}
    # catalog.py generates a separate target for each expected direction.
    # Its row text can contain unrelated accounting values.
    if target.get('direction') and not evidence.get('time'):
        return 'EXPECTED_EVENT', 'low', None
    date, conflict = _day(evidence, row)
    if conflict or row.get('weekday_mismatch') or evidence.get('weekday_mismatch') or (
            evidence.get('reason') == 'error_day_weekday_mismatch'):
        return 'DATE_CONFLICT', 'high', None
    if evidence.get('status') == 'conflict' or evidence.get('reason') == 'engine_conflict':
        return 'EVENT_CONFLICT', 'high', None
    clock = evidence.get('time') or target.get('time')
    direction = evidence.get('direction') or target.get('direction')
    if not clock:
        return 'UNASSOCIATED_EVENT', 'high' if CLOCK.search(evidence.get('text') or '') else 'medium', None
    same = by_time.get(clock, ())
    if not date:
        return 'UNRESOLVED_DATE', 'high', None
    matches = [(e,a) for e,a in same if a['date'] == date]
    if not matches:
        return ('MISSING_EVENT', 'critical', None) if direction in ('E','U') else ('UNKNOWN_DIRECTION','high',None)
    if direction and not any(a['direction'] == direction for _,a in matches):
        return 'DIRECTION_CONFLICT', 'high', None
    if len(matches) != 1:
        return 'AMBIGUOUS_EVENT', 'high', None
    entity = matches[0][0]
    if inferred(entity):
        return 'INFERRED_DIRECTION', 'medium', entity['id']
    return 'UNASSOCIATED_EVENT', 'high', entity['id']


def classify_gaps(page, *, reviewed=None):
    """Map each open gap to its category, priority and optional matching event ID."""
    view = page['integration_context']
    targets = view['targets']
    by_time = defaultdict(list)
    for entity in page['entities']:
        if entity['type'] == 'event' and not entity.get('excluded') and event_pairing_status(entity) == 'READY':
            attrs = event_attributes(entity)
            by_time[attrs['time']].append((entity, attrs))
    result = {}
    dependents = defaultdict(set)
    pending = [g for g in page['gaps'] if g['status'] in PENDING]
    for gap in pending:
        if gap['type'] != 'unresolved_event':
            continue
        target = targets.get(gap.get('integration_target'))
        if gap['status'] == 'CONFLICTING':
            item = ('EVENT_CONFLICT', 'high', None)
        elif target:
            row = view.get('row_dates', {}).get(target.get('line')) or {}
            item = _event(target, row, by_time)
        else:
            item = ('UNASSOCIATED_EVENT', 'high', None)
        result[gap['gap_id']] = item
        for parent in gap.get('depends_on', ()):
            dependents[parent].add(item[0])
    uses = Counter(ref for _,_,ref in result.values() if ref)
    for gap in pending:
        key = gap['gap_id']
        if key in result:
            if uses[result[key][2]] > 1:
                result[key] = ('AMBIGUOUS_EVENT', 'high', None)
            continue
        if gap['type'] == 'unresolved_period':
            result[key] = ('UNRESOLVED_PERIOD', 'high', None)
        elif gap['type'] == 'unresolved_date':
            target = targets.get(gap.get('integration_target')) or {}
            evidence = target.get('evidence') or {}
            row = view.get('row_dates', {}).get(target.get('line')) or {}
            if gap['status'] == 'CONFLICTING' or row.get('weekday_mismatch') or evidence.get('weekday_mismatch') or _day(evidence,row)[1]:
                result[key] = ('DATE_CONFLICT', 'high', None)
            elif dependents[key] == {'EXPECTED_EVENT'} and not evidence.get('time'):
                result[key] = ('EXPECTED_DATE', 'low', None)
            else:
                result[key] = ('UNRESOLVED_DATE', 'high', None)
        elif gap['type'] == 'missing_daily_row':
            result[key] = ('MISSING_DAILY_ROW', 'high', None)
        elif gap['type'] in {'ocr_quality','technical_blocker','revision_conflict','historical_conflict','incomplete_event','ai_review','manual_review'}:
            result[key] = (gap['type'].upper(), 'high', None)
        else:
            result[key] = ('PAGE_REVIEW', 'medium', None)
    return {key: (category, residual_gap_priority(page, gap_priority(category,
        uncertain_association=(category == 'UNASSOCIATED_EVENT' and
                               (priority == 'medium' or ref is not None))), reviewed), ref)
        for key, (category, priority, ref) in result.items()}
