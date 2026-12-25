"""Operational severity, independent of evidence origin and delivery admission."""

LEVELS = ('critical', 'high', 'medium', 'low')
GAP_LEVELS = {
    'MISSING_EVENT': 'critical', 'MISSING_DAILY_ROW': 'high',
    'DATE_CONFLICT': 'high', 'EVENT_CONFLICT': 'high',
    'DIRECTION_CONFLICT': 'high', 'AMBIGUOUS_EVENT': 'high',
    'UNRESOLVED_DATE': 'high', 'UNRESOLVED_PERIOD': 'high',
    'UNKNOWN_DIRECTION': 'high', 'UNASSOCIATED_EVENT': 'high',
    'INFERRED_DIRECTION': 'medium', 'PAGE_REVIEW': 'medium',
    'OCR_QUALITY': 'high', 'TECHNICAL_BLOCKER': 'critical', 'REVISION_CONFLICT': 'high',
    'HISTORICAL_CONFLICT': 'high', 'INCOMPLETE_EVENT': 'high', 'AI_REVIEW': 'high', 'MANUAL_REVIEW': 'high',
    'EXPECTED_EVENT': 'low', 'EXPECTED_DATE': 'low',
}
PAGE_LEVELS = {
    'critical': 'critical', 'ai_not_recovered': 'critical',
    'extraction_error': 'critical', 'source_mismatch': 'critical',
    'review_pending': 'high',
}


def gap_priority(category, *, uncertain_association=False):
    # A represented punch or an association without a proven missing clock
    # is not in itself a missing count.
    if category == 'UNASSOCIATED_EVENT' and uncertain_association:
        return 'medium'
    return GAP_LEVELS[category]


def observation_priority(issue):
    """Call only for occurrences absent from the final READY representation."""
    return PAGE_LEVELS['ai_not_recovered']


def page_issue_priority(kind):
    return PAGE_LEVELS[kind]


def manually_reviewed(page, reviewed=None):
    """Use the same acknowledgement as the operational delivery selector."""
    if reviewed is not None:
        return page.get('page_ref') in reviewed
    return any(g['status'] == 'MANUAL_CLOSED' for g in page['gaps'])


def residual_gap_priority(page, priority, reviewed=None):
    """Retain parser evidence for audit, but reserve critical for actionable loss.

    Reviewed pages use actual unrepresented observations as critical evidence.
    An incomplete review itself remains high, not a second critical punch.
    """
    if priority != 'critical':
        return priority
    review = page.get('ai_review')
    if manually_reviewed(page, reviewed) or (review is not None and review.get('status') == 'ok'):
        return 'medium'
    if review is not None:
        return 'high'
    return priority
