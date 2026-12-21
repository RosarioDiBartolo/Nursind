"""Read-only attribution of READY punches to optional recovery strategies."""
from collections import Counter
from core.semantic.models import event_pairing_status

STRATEGIES = ('adjacent', 'period_recovery')
ADJACENT_METHODS = frozenset({'adjacent_movements', 'adjacent_page_movements'})


def event_strategies(entity):
    if entity.get('type') != 'event' or event_pairing_status(entity) != 'READY':
        return []
    date = (entity.get('attribute_provenance') or {}).get('date') or {}
    # A subsequent explicit human date correction supersedes the inferred date.
    if date.get('origin') == 'manual_integration' and date.get('revision_id') and not date.get('ai_evidence'):
        return []
    evidence = date.get('ai_evidence') or entity.get('ai_evidence') or {}
    tags = []
    if evidence.get('date_method') in ADJACENT_METHODS:
        tags.append('adjacent')
    if date.get('method') == 'documentary_calendar' or (
        entity.get('derived_from_period') and date.get('method') == 'manual_period_and_day'
    ):
        tags.append('period_recovery')
    return tags


def strategy_counts(page):
    return dict(Counter(tag for e in page['entities'] for tag in event_strategies(e)))


def matches_strategy(row, strategy):
    if not strategy:
        return True
    counts = row.get('strategy_counts') or {}
    if strategy == 'any':
        return any(counts.values())
    if strategy not in STRATEGIES:
        raise ValueError('Unknown recovery strategy')
    return counts.get(strategy, 0) > 0
