"""Operational severity, independent of evidence origin and delivery admission."""

LEVELS = ('critical', 'high', 'medium', 'low')
GAP_LEVELS = {
    'MISSING_EVENT': 'critical',
    'DATE_CONFLICT': 'high', 'EVENT_CONFLICT': 'high',
    'DIRECTION_CONFLICT': 'high', 'AMBIGUOUS_EVENT': 'high',
    'UNRESOLVED_DATE': 'high', 'UNRESOLVED_PERIOD': 'high',
    'UNKNOWN_DIRECTION': 'high', 'UNASSOCIATED_EVENT': 'high',
    'INFERRED_DIRECTION': 'medium', 'PAGE_REVIEW': 'medium',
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
