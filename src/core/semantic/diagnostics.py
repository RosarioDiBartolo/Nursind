"""Orthogonal extraction, reliability and traceability indicators for Effective."""
from collections import Counter, defaultdict

from core.semantic.gap_diagnostics import classify_gaps, inferred
from core.semantic.gap_resolution import spatial_status
from core.semantic.gap_impact import impacts
from core.semantic.models import event_pairing_status
from core.semantic.event_coverage import page_coverage
from core.semantic.issue_priorities import observation_priority, page_issue_priority
from core.semantic.page_classification import classification, closed_classification

from core.semantic.page_state import functional_state, PENDING

POLICY = 'residual-v6'
SOFT = {'EXPECTED_EVENT', 'EXPECTED_DATE', 'INFERRED_DIRECTION', 'PAGE_REVIEW'}
SIGNALS = {'unmatched_punch_candidates', 'uncertain_clock_signals', 'error_unresolved_movements'}


def spatial_warning(entity):
    if entity['type'] not in ('event', 'date', 'period', 'daily_row'):
        return None
    evidence = [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', [])]
    if any(e.get('reported_bbox') and e.get('position_verification') == 'unverified' for e in evidence):
        return 'unverified_bbox'
    if spatial_status(entity['anchor']) == 'unanchored' and not entity.get('observed_position'):
        return 'unanchored'
    return None


def diagnose(page, decisions=(), *, reviewed=None):
    gaps = classify_gaps(page, reviewed=reviewed)
    record, quality = page['page_record'], page['quality']
    state = quality.get('documentary_state', quality['parser'])
    functional = functional_state(page)
    categories = Counter(category for category, _, _ in gaps.values())
    warnings = Counter(filter(None, map(spatial_warning, page['entities'])))
    events = [e for e in page['entities'] if e['type']=='event' and not e.get('excluded')]
    ready = {e['id'] for e in events if event_pairing_status(e)=='READY'}
    inferred_count = sum(e['id'] in ready and inferred(e) for e in events)
    superseded = Counter(g['resolution_method'] for g in page['gaps']
                         if g['status'] == 'COVERED' and g.get('resolution_method', '').startswith(
                             ('ai_revised_', 'ai_superseded_', 'ai_verified_calendar', 'ai_calendar_', 'ai_spatial_calendar_')))
    issues = Counter(d['action'] for d in decisions if d['action'] not in ('added','confirmed','updated')
                     and not (d['action']=='protected' and d.get('association')=='exact' and d.get('entity_id') in ready))
    coverage = page_coverage(page, decisions) if page.get('ai_review') is not None else None
    ai_priorities = Counter(observation_priority(i) for i in (coverage or {}).get('unrecovered', ()))
    if coverage and coverage['review_status'] != 'ok':
        ai_priorities[page_issue_priority('review_pending')] += 1
    if coverage is not None:
        issues = Counter(coverage['not_recovered_reasons'])
        if coverage['review_status'] != 'ok':
            issues['review_pending'] += 1
    blockers = set(categories) - SOFT
    if issues:
        blockers.add('AI_REVIEW')
    if record.get('source_mismatch'):
        blockers.add('SOURCE_MISMATCH')
    if page['integration_context'].get('validation', {}).get('issues'):
        blockers.add('VALIDATION')
    if quality.get('state_conflict') or any(r['status']=='conflicting' for r in page.get('entity_revisions', [])):
        blockers.add('REVISION_CONFLICT')
    if any(g['status'] in ('CONFLICTING','NOT_REVIEWABLE') for g in page['gaps']):
        blockers.add('BLOCKED_GAP')
    if len(ready) != len(events):
        blockers.add('INCOMPLETE_EVENT')
    reasons = set(filter(None, (record.get('quality_reasons') or '').split(';')))
    residual = set()
    if categories['PAGE_REVIEW']:
        residual = reasons or {'unknown_page_quality'}
        # A stale parser warning can be discounted only for a documented
        # recovery. Unknown causes and unproven absences stay visible.
        recovered = any(g['type']=='unresolved_event' and g['status'] in ('RESOLVED', 'COVERED')
                        and set(g.get('resolved_by', [])) & ready for g in page['gaps'])
        if ready and not blockers and (recovered or categories['INFERRED_DIRECTION']):
            residual = residual - SIGNALS
        if residual:
            blockers.add('PAGE_REVIEW')
    if quality.get('state_revision') and functional == 'REVIEW_REQUIRED':
        blockers.add('MANUAL_REVIEW')
    if closed_classification(page) and functional in {'READY','EXCLUDED','CLOSED_WITH_LIMITATIONS'}:
        # The raw coverage and rejected observations remain available for audit,
        # but the human decision settles the documentary discrepancies.
        issues.clear()
        ai_priorities.clear()
        blockers.intersection_update({'SOURCE_MISMATCH'})
        residual.clear()
    elif classification(page):
        blockers.add('MANUAL_REVIEW')
    if state in ('NON_ATTENDANCE','EMPTY_VALID'):
        extraction = 'not_applicable'
    elif record.get('source_mismatch') or state in ('EXTRACTION_ERROR','FAILED','UNSUPPORTED'):
        extraction = 'unknown'
    elif blockers:
        extraction = 'partial' if ready else 'unknown'
    elif state == 'COMPLETE' or (ready and functional == 'READY') or (ready and categories['PAGE_REVIEW']):
        extraction = 'complete'
    else:
        extraction = 'unknown'
    reliability = ('review' if blockers else 'inferred' if inferred_count else
                   'unverified' if categories['EXPECTED_EVENT'] or categories['EXPECTED_DATE'] else
                   'unknown' if extraction == 'unknown' else 'not_applicable' if extraction == 'not_applicable' else 'no_alerts')
    if superseded and reliability == 'no_alerts':
        reliability = 'unverified'
    impact = impacts(page, gaps)
    return gaps, dict(functional_state=functional, operational_impact=dict(Counter(i for i, _ in impact.values())),
                      date_causes=dict(Counter(c for _, c in impact.values() if c)),
                      extraction=extraction, reliability=reliability, superseded_evidence=dict(superseded),
                      traceability='warnings' if warnings else 'no_alerts' if page['entities'] else 'unknown',
                      spatial_issues=dict(warnings), inferred_events=inferred_count,
                      categories=dict(categories), blockers=sorted(blockers),
                      residual_reasons=sorted(residual), ai_issues=dict(issues), ai_priorities=dict(ai_priorities))


def diagnostics_report(pages, report):
    decisions = defaultdict(list)
    for d in report.get('ai_review', {}).get('decisions', []):
        decisions[d['page_ref']].append(d)
    totals = {k:Counter() for k in ('functional_state','extraction','reliability','traceability','categories',
                                   'operational_impact','date_causes','priorities','spatial_issues','superseded_evidence','residual_reasons','blockers','ai_issues','ai_priorities')}
    by_page = {}
    inferred_count = 0
    for page in pages:
        ref = page['page_ref']
        gaps, summary = diagnose(page, decisions.get(ref, ()))
        by_page[ref] = summary
        inferred_count += summary['inferred_events']
        totals['priorities'].update(priority for _,priority,_ in gaps.values())
        for field in totals.keys() - {'priorities'}:
            value = summary[field]
            totals[field].update([value] if isinstance(value,str) else value)
    if len(by_page) != report['total_pages'] or sum(totals['categories'].values()) != sum(report['gap_states'].get(s,0) for s in PENDING):
        raise ValueError('Inconsistent diagnostic projection')
    return dict(policy=POLICY, inferred_events=inferred_count, by_page=by_page,
                **{k:dict(v) for k,v in totals.items()})
