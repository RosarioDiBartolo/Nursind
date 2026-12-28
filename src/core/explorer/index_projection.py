"""Materialize compact page rows and pre-evaluated operational selections."""
from collections import Counter
from pathlib import PureWindowsPath

from core.pipeline.fingerprints import fingerprint
from core.semantic.delivery_gaps import DeliveryGaps, page_selection
from core.semantic.event_coverage import page_coverage
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.issue_priorities import LEVELS, page_issue_priority
from core.semantic.manual_gap_review import MANUAL, original_gap
from core.semantic.models import event_pairing_status
from core.semantic.page_calendar import page_calendar
from core.semantic.page_state import PENDING, functional_state

AI_ISSUES = {'ambiguous', 'unresolved', 'global_conflict', 'skipped', 'protected'}


def project_page(page, document, ordinal, stage, decisions, *, coverage=None, legacy=True):
    record = page['page_record']
    ref, key = page['page_ref'], record.get('source_doc_json') or document
    doc, number = PureWindowsPath(key).name, int(record.get('page_no') or ordinal)
    if not doc or doc in ('.', '..') or ':' in doc:
        raise ValueError('Invalid page identity')
    coverage = page_coverage(page) if coverage is None else coverage
    counts, gaps = Counter(), []
    published_manual = 0
    for gap in page['gaps']:
        published_manual += gap['status'] == MANUAL
        base = original_gap(gap) if stage == 'effective' else gap
        if base['status'] not in PENDING:
            continue
        if legacy:
            gaps.append([base['gap_id'], fingerprint(base), base['reason'], base.get('reviewable', True)])
        if base.get('reviewable', True):
            counts['gap', base['reason']] += 1
    ai = None
    if page.get('ai_review') is not None:
        ai = {k:coverage[k] for k in ('review_status', 'observed_ai', 'represented',
                                      'not_recovered', 'not_recovered_reasons')}
        for reason, count in ai['not_recovered_reasons'].items():
            counts['ai', reason] += count
        if ai['review_status'] != 'ok':
            counts['ai', 'review_pending'] += 1
    else:
        for decision in decisions:
            if decision['action'] in AI_ISSUES:
                counts['ai', decision['action']] += 1
    if str(record.get('review_required', '')).lower() == 'true':
        counts['page', record['quality_state']] += 1
    selections = {}
    if legacy:
        opened = classify_gaps(page, reviewed=frozenset())
        for name, reviewed in [('open', frozenset()), ('manual', frozenset({ref}))]:
            selected = page_selection(page, opened, reviewed, coverage)
            selections[name] = {k:selected[k] for k in ('counts','reasons')}
    origins = Counter()
    for e in page['entities']:
        if e['type'] != 'event' or event_pairing_status(e) != 'READY':
            continue
        sources = {e['provenance']['origin']} | {e.get('attribute_provenance', {}).get(k, {}).get('origin')
                                               for k in ('date','time','direction')}
        origin = next(o for o in ('manual_integration','ai_integration','documentary_verified','parser') if o in sources)
        origins[origin] += 1
    row = dict(doc=doc, key=key, ref=ref, page=number, name=record.get('source_file_name') or doc,
               employee=record.get('source_employee') or '', events=int(record.get('events_extracted') or 0),
               employee_id=record.get('source_employee_id') or record.get('employee_id'),
               page_kind=record.get('page_kind') or 'unknown',
               documentary_state=page['quality'].get('documentary_state'),
               source_sha256=record.get('source_digest') if not record.get('source_mismatch') else None,
               state=functional_state(page), issues=[dict(source=s, kind=k, count=n)
                    for (s,k),n in counts.items()], event_coverage=ai,
               calendar=page_calendar(page), ready_by_origin=dict(origins),
               operational_issues=None)
    return dict(row=row, gaps=gaps, manual=published_manual, selections=selections,
                source_file_id=record.get('source_file_id') or document,
                document=document, ordinal=ordinal)


def operational_projection(records, coverage, failed, reviewed):
    """Apply live acknowledgements and technical failures to precomputed selections."""
    delivery = DeliveryGaps(failed, reviewed=reviewed)
    for item in records:
        row = item['row']
        record = dict(source_file_id=item['source_file_id'], page_no=row['page'],
                      source_employee=row['employee'])
        selected = item['selections']['manual' if row['ref'] in reviewed else 'open']
        delivery.add_selection(record, item['document'], item['ordinal'], selected)
    selected, files = delivery.finish()
    priorities = Counter(dict.fromkeys(LEVELS, 0))
    for item in files.values():
        for kind, count in item['counts'].items():
            priorities[page_issue_priority(kind)] += count
    return dict(coverage=coverage, delivery=selected, delivery_files=files,
                delivery_priorities=dict(priorities))


def operational_issues(item, summary):
    row = item['row']
    detail = summary['delivery_files'].get(item['source_file_id'], {}).get('page_details', {}).get(str(row['page']), {})
    issues = [dict(source='review', kind=k, count=n)
              for k,n in detail.get('counts', {}).items() if k != 'ai_not_recovered']
    issues.extend(dict(source='review', kind=k, count=n) for k,n in detail.get('reasons', {}).items())
    return issues
