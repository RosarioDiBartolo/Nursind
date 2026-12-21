"""Evidence-bound human classification of a composed page.

Original AI observations and parser entities remain immutable. A closed
classification acknowledges only the evidence actually inspected.
"""
from core.integration.page_revisions import STATES
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import CLOSED, event_pairing_status
from core.semantic.manual_gap_review import apply_page, original_gap, reviewed_gaps
from core.semantic.event_coverage import page_coverage
from core.semantic.page_state import refresh_state, issue_gap, functional_state, STATES as FUNCTIONAL, SETTLED

SCHEMA = 'nursind.page-classification.v1'


def is_classification(payload):
    return isinstance(payload, dict) and payload.get('schema') == SCHEMA


def classification(page):
    return page.get('quality', {}).get('manual_classification')


def closed_classification(page):
    current = classification(page)
    return bool(current and current['status'] == 'active' and current['state'] in CLOSED | SETTLED)


def evidence_identity(page):
    # Sort identities rather than depend on the ordering of SQLite rows.
    return fingerprint(dict(
        revision=page['integration_context']['revision'],
        source_digest=page['integration_context']['page'].get('source_digest'),
        entities=sorted(page['entities'], key=lambda e:e['id']),
        gaps=sorted(map(original_gap,page['gaps']), key=lambda g:g['gap_id']),
        ai_review=page.get('ai_review'),
        manual_ai_overrides=page.get('manual_ai_overrides', {}),
    ))


def incompatibility(page, state):
    if page['page_record'].get('source_mismatch'):
        return 'source_mismatch'
    if functional_state(page) == 'BLOCKED' and state in CLOSED | SETTLED:
        return 'technical_blocker'
    ready = any(e['type']=='event' and event_pairing_status(e)=='READY' for e in page['entities'])
    if state in ('EMPTY_VALID','NON_ATTENDANCE','EXCLUDED') and ready:
        return 'ready_events_present'
    if state == 'BLOCKED' and functional_state(page) != 'BLOCKED':
        return 'no_technical_blocker'
    if state == 'READY' and functional_state(page) != 'READY':
        return 'residual_gaps_present'
    if state == 'CLOSED_WITH_LIMITATIONS' and functional_state(page) != 'REVIEW_REQUIRED':
        return 'no_open_operational_gaps'
    if state == 'COMPLETE' and not ready:
        return 'no_ready_events'
    return None


def prepare_classification(page, state, reason=''):
    if state not in set(STATES) | FUNCTIONAL or not isinstance(reason,str) or len(reason)>4000:
        raise ValueError('Invalid page classification')
    problem = incompatibility(page,state)
    if problem:
        raise ValueError(problem)
    return dict(schema=SCHEMA,state=state,reason=reason.strip(),evidence=evidence_identity(page))


def apply_classification(page, payload):
    """Apply after every event strategy and manual correction, before projection."""
    state=payload['state']
    problem=incompatibility(page,state)
    if not problem and state in CLOSED | SETTLED and payload['evidence']!=evidence_identity(page):
        problem='evidence_changed'
    quality=dict(page['quality'])
    result=dict(page,quality=quality,page_record=dict(page['page_record']))
    meta=dict(state=state,status='stale' if problem else 'active',
              reason=payload.get('reason',''),conflict=problem,dismissed_ai=[])
    quality['manual_classification']=meta
    if problem:
        # Keep new evidence visible and force operational review.
        result['gaps'] = [*result['gaps'], issue_gap(result, 'revision_conflict', problem)]
        return refresh_state(result)
    quality.update(effective_state=state,effective_complete=state in CLOSED,state_origin='manual_override')
    result['page_record'].update(quality_state=state,review_required=state not in CLOSED)
    if state in CLOSED | SETTLED:
        meta['dismissed_ai']=page_coverage(page)['unrecovered']
        result=apply_page(result,reviewed_gaps(page),acknowledge_ai=True)
    elif state == 'REVIEW_REQUIRED':
        result['gaps'] = [*result['gaps'], issue_gap(result, 'manual_review', 'manual_review_requested')]
    return refresh_state(result)
