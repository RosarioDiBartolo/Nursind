"""Bound calendar alternatives to independently attested dates on the page."""
from datetime import date

from core.events.extraction.attendance_period import calendar_agrees
from core.parsing import calendar_dow


def period_diagnostic(view):
    """Audit the original period, credible alternatives and remaining ambiguity."""
    rows = list(view.get('row_dates', {}).values())
    if not any(row.get('weekday_mismatch') for row in rows):
        return None
    original = view.get('period')
    header = view.get('period_evidence') or {}
    witnesses = []
    for row in view.get('date_evidence', ()):
        if not (row.get('raw_date') and row.get('word_indices') and row.get('line_id')):
            continue
        try:
            printed = date.fromisoformat(row['raw_date'])
        except (TypeError, ValueError):
            continue
        if row.get('dow') and calendar_dow(printed) != row['dow']:
            continue
        witnesses.append(dict(date=printed.isoformat(), line=row['line_id'],
                              word_indices=row['word_indices']))

    candidates = {row['date'][:7] for row in witnesses}
    if original and header.get('anchors'):
        candidates.add(original)
    if not candidates:
        return None

    days = [(row['day'], row.get('dow') or None) for row in rows if row.get('day')]
    established = {row['date'][:7] for row in rows if row.get('date') and not row.get('weekday_mismatch')}
    compatible = []
    for period in sorted(candidates):
        try:
            month = date.fromisoformat(f'{period}-01')
        except ValueError:
            continue
        if established <= {period} and calendar_agrees(month.year, month.month, days):
            compatible.append(period)
    # Calendar consistency alone never authorizes selecting a period.
    printed = {row['date'] for row in witnesses}
    independent = any(a['line'] != b['line'] and a['date'] != b['date']
                      and not set(a['word_indices']).intersection(b['word_indices'])
                      for i,a in enumerate(witnesses) for b in witnesses[i+1:])
    proposed = compatible[0] if len(compatible) == 1 and len(printed) > 1 and (
        independent and {d[:7] for d in printed} == set(compatible)
    ) else None
    return dict(original=original, candidates=sorted(candidates), compatible=compatible,
                suggested_period=proposed, witnesses=witnesses)
