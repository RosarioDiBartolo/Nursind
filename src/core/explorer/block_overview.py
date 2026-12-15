"""Compact read-only block metrics from the same summaries as delivery."""
from functools import lru_cache

from core.explorer.storage import file_version
from core.semantic.delivery_gaps import revision
from core.semantic.generation_storage import RECEIPT
from core.semantic.publication import generation, manifest, published_summary

METRICS = ('employees', 'documents', 'pages', 'recovery_pages',
           'documents_without_page', 'critical_issues', 'high_issues')


def _stamps(root, info):
    folder = generation(root, info['stage'], info)
    return (file_version(folder/'gap_summary.json'), file_version(folder/RECEIPT))


@lru_cache(maxsize=128)
def _load_counts(root, stage, ident, policy_revision, stamps):
    """Cache only small projections, not entire documents or gap reports."""
    info = manifest(root, stage)
    if info['generation'] != ident:
        raise ValueError('Publication changed during overview')
    summary = published_summary(root, info)
    coverage, delivery = summary['coverage'], summary['delivery']
    return dict(employees=coverage['employees'], documents=coverage['documents'],
                pages=coverage['pages'], recovery_pages=delivery['pages'],
                documents_without_page=sum('document' in f['page_details']
                    for f in summary['delivery_files'].values()),
                critical_issues=summary['delivery_priorities']['critical'],
                high_issues=summary['delivery_priorities']['high'])


def lot_overview(root, available, pending=()):
    info = available['effective'] or available['parsed']
    if not info:
        return dict(status='unavailable', stage=None, counts=None, pending_periods=0)
    stage, ident = info['stage'], info['generation']
    token, stamps = revision(root, stage=stage), _stamps(root, info)
    counts = _load_counts(root, stage, ident, token, stamps)
    if (revision(root, stage=stage) != token or _stamps(root, info) != stamps
            or manifest(root, stage)['generation'] != ident):
        raise ValueError('Publication or review changed during overview')
    return dict(status=('pending_periods' if pending else 'current' if stage=='effective'
                        else 'parsed_only'), stage=stage, counts=counts, pending_periods=len(pending))


def workload(counts):
    """A lot-level workload hint, not a new semantic gap priority."""
    if counts is None:
        return 'unknown'
    pages, recovery = counts['pages'], counts['recovery_pages']
    if recovery >= 100 or (pages and recovery * 10 >= pages):
        return 'high'
    if recovery or counts['documents_without_page']:
        return 'remaining'
    return 'clear'


def summarize_block(rows):
    known = [r for r in rows if r['counts'] is not None]
    totals = {k:sum(r['counts'][k] for r in known) for k in METRICS} if known else None
    return dict(lots=sorted(rows, key=lambda r: (
                    r['counts'] is None, -(r['counts'] or {}).get('recovery_pages', 0),
                    r['name'].casefold())),
                totals=totals, lot_count=len(rows), known_lots=len(known),
                estimated_lots=sum(r['status']=='parsed_only' for r in rows),
                pending_lots=sum(r['status']=='pending_periods' for r in rows),
                remaining_lots=sum(r['workload'] in ('high','remaining') for r in rows))
