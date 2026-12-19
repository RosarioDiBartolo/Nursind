"""Functional page state: a projection of residual gaps and documentary evidence."""
from dataclasses import asdict

from core.semantic.models import Gap, SpatialAnchor, entity_id, event_pairing_status

STATES = frozenset({'READY', 'REVIEW_REQUIRED', 'BLOCKED', 'EXCLUDED', 'CLOSED_WITH_LIMITATIONS'})
SETTLED = frozenset({'READY', 'EXCLUDED', 'CLOSED_WITH_LIMITATIONS'})
TECHNICAL = {'EXTRACTION_ERROR', 'PARSER_ERROR', 'FAILED', 'NOT_PROCESSED'}
LIMITATIONS = {'MANUAL_CLOSED', 'UNRESOLVABLE', 'ACCEPTED', 'NOT_REVIEWABLE'}
PENDING = {'OPEN', 'CONFLICTING'}
GRAPHICAL = {'unanchored', 'unverified_bbox', 'missing_anchor', 'missing_bbox', 'spatial_warning'}


def operational(gap):
    return gap.get('type') not in GRAPHICAL and gap.get('reason') not in GRAPHICAL


def functional_state(page):
    gaps = [g for g in page.get('gaps', ()) if operational(g)]
    quality = page.get('quality', {})
    documentary = quality.get('documentary_state', quality.get('parser'))
    # Legacy publications may predate technical gaps. New canonical pages
    # always materialize the technical condition in refresh_state.
    if 'functional_state' not in quality and (documentary in TECHNICAL or page.get('page_record', {}).get('source_mismatch')):
        return 'BLOCKED'
    if any(g['type'] == 'technical_blocker' and g['status'] in PENDING | LIMITATIONS for g in gaps):
        return 'BLOCKED'
    if any(g['status'] in PENDING for g in gaps):
        return 'REVIEW_REQUIRED'
    manual = quality.get('manual_classification') or {}
    if not manual and quality.get('state_revision_applied'):
        revision = quality.get('state_revision') or {}
        manual = {'status':'active', 'state':revision.get('value')}
    if manual.get('status') == 'active' and manual.get('state') in {'EXCLUDED','NON_ATTENDANCE'} and not any(e['type'] == 'event' and not e.get('excluded') for e in page.get('entities', ())):
        return 'EXCLUDED'
    if any(g['status'] in LIMITATIONS for g in gaps):
        return 'CLOSED_WITH_LIMITATIONS'
    if documentary == 'NON_ATTENDANCE' and not any(e['type'] == 'event' and not e.get('excluded') for e in page.get('entities', ())):
        return 'EXCLUDED'
    return 'READY'


def issue_gap(page, kind, reason, *, reviewable=True, status='OPEN'):
    ref = page['page_ref']
    gap = asdict(Gap(entity_id(ref, 'gap', [kind, reason]), ref, kind, None, ref,
                     reason, SpatialAnchor(), page['integration_context']['revision'], reviewable,
                     status=status))
    # Workspace composes these gaps in memory; Effective persists them as JSON.
    # Keep both representations identical without a serialization round-trip.
    gap['depends_on'] = list(gap['depends_on'])
    for field in ('line_ids', 'word_indices', 'boxes'):
        gap['anchor'][field] = list(gap['anchor'][field])
    return gap


def observation_issues(page):
    """Stored observations: distinguish semantic discrepancies from lost geometry."""
    if not page.get('observations'):
        return []
    from core.integration.revision_values import event_attributes
    ready = [event_attributes(e) for e in page['entities'] if e['type'] == 'event'
             and event_pairing_status(e) == 'READY']
    issues = []
    for observation in page.get('observations', ()):
        state = (observation.get('reconciliation') or {}).get('state')
        if observation.get('source_status') in {'CHANGED','MISSING','UNVERIFIED'}:
            issues.append(observation.get('observation_id'))
            continue
        if observation.get('type','event') != 'event' or not observation.get('time') or state == 'MATCHED':
            continue
        day = observation.get('date') or (observation.get('association') or {}).get('date')
        direction = observation.get('direction')
        exact = day and direction and sum(e['date'] == day and e['direction'] == direction
                                         and e['time'] == observation['time'] for e in ready) == 1
        if not exact and state in {'MISSING','DIFFERENT','AMBIGUOUS','UNRESOLVED','STALE',
                                   'UNMATCHED','POSSIBLE_CORRECTION','REVIEW_CONTEXT','REVIEW_COORDINATES'}:
            issues.append(observation.get('observation_id'))
    return sorted({i for i in issues if i})


def refresh_state(page, *, decisions=()):
    """Refresh derived evidence gaps, then project exactly one functional state.

    Documentary labels and legacy revision records remain available for audit.
    Existing manual gap decisions are never overwritten here.
    """
    quality, record = page['quality'], page['page_record']
    documentary = quality.setdefault('documentary_state', quality.get('parser', record.get('quality_state')))
    derived = []
    if record.get('source_mismatch') or documentary in TECHNICAL:
        derived.append(issue_gap(page, 'technical_blocker', 'source_mismatch' if record.get('source_mismatch') else documentary, reviewable=False))
    if not record.get('source_digest') and 'source_digest' in record and any(g['status'] in PENDING for g in page['gaps']):
        derived.append(issue_gap(page, 'technical_blocker', 'source_identity_missing', reviewable=False))
    revision = quality.get('state_revision') or {}
    if revision.get('value') in {'PARTIAL','AMBIGUOUS','UNRECOGNIZED','UNSUPPORTED','REVIEW_REQUIRED'}:
        derived.append(issue_gap(page, 'manual_review', 'manual_review_requested'))
    if quality.get('state_conflict') or any(r.get('status') == 'conflicting' for r in page.get('entity_revisions', ())):
        derived.append(issue_gap(page, 'revision_conflict', 'conflicting_revision'))
    observations = observation_issues(page)
    if observations:
        gap = issue_gap(page, 'ai_review', 'unresolved_stored_observations')
        gap['observation_ids'] = observations
        derived.append(gap)
    if page.get('agent_reviews'):
        from core.pipeline.fingerprints import fingerprint
        latest = {fingerprint(r.get('source')): r for r in page['agent_reviews']}
        incomplete = sorted(r['observation_id'] for r in latest.values()
                            if r.get('agent_status') != 'ok' and r.get('observation_id'))
        if incomplete:
            gap = issue_gap(page,'ai_review','incomplete_stored_review')
            gap['observation_ids'] = incomplete
            derived.append(gap)
    if any(e['type'] == 'event' and not e.get('excluded') and event_pairing_status(e) != 'READY' for e in page['entities']):
        derived.append(issue_gap(page, 'incomplete_event', 'incomplete_event'))
    if page.get('ai_review') is not None:
        from core.semantic.event_coverage import page_coverage
        coverage = page_coverage(page, decisions)
        if coverage['review_status'] != 'ok' or coverage['not_recovered']:
            derived.append(issue_gap(page, 'ai_review', 'unresolved_ai_observations'))
    page['gaps'] = list(page['gaps'])
    previous = {g['gap_id']: g for g in page['gaps']}
    for gap in derived:
        if gap['gap_id'] not in previous:
            page['gaps'].append(gap)
        elif (previous[gap['gap_id']]['status'] in {'RESOLVED','COVERED','REDUNDANT'}
              or previous[gap['gap_id']].get('observation_ids') != gap.get('observation_ids')):
            page['gaps'] = [gap if g['gap_id'] == gap['gap_id'] else g for g in page['gaps']]
    # Reclose derived gaps only when final evidence really removes their cause.
    derived_ids = {g['gap_id'] for g in derived}
    ready = [e['id'] for e in page['entities'] if e['type'] == 'event'
             and event_pairing_status(e) in {'READY','EXCLUDED'}]
    for gap in page['gaps']:
        if gap['gap_id'] in derived_ids or gap['status'] != 'OPEN':
            continue
        if gap['type'] == 'incomplete_event' and ready:
            gap.update(status='RESOLVED', resolved_by=ready, resolution_method='final_event_readiness')
        elif gap['type'] == 'ai_review' and (page.get('ai_review') is not None or page.get('observations') or page.get('agent_reviews')):
            gap.update(status='COVERED', resolved_by=ready, resolution_method='final_observation_coverage')

    state = functional_state(page)
    quality.update(functional_state=state, parser_state=quality.get('parsed_state', state), computed_state=state,
                   effective_state=state, effective_complete=state in SETTLED)
    record.update(documentary_state=documentary, quality_state=state, review_required=state == 'REVIEW_REQUIRED')
    return page


def review_required(page):
    return functional_state(page) == 'REVIEW_REQUIRED'


def apply_page_revision(page):
    """Honor a previously accepted classification against its exact parser revision.

    Acknowledgement settles limitations, not the underlying documentary evidence.
    It runs before direct AI replay, so newer AI issues are not pre-authorized.
    """
    quality = page['quality']
    revision = quality.get('state_revision') or {}
    value = revision.get('value')
    if value not in {'COMPLETE','EMPTY_VALID','NON_ATTENDANCE','EXCLUDED','CLOSED_WITH_LIMITATIONS'}:
        return page
    if functional_state(page) == 'BLOCKED':
        return page
    if value in {'EMPTY_VALID','NON_ATTENDANCE','EXCLUDED'} and any(e['type'] == 'event' and not e.get('excluded') for e in page['entities']):
        page['gaps'].append(issue_gap(page, 'revision_conflict', 'ready_events_present'))
    else:
        page['gaps'] = [dict(g,status='ACCEPTED',accepted_status=g['status'],
                             acceptance_revision=revision['revision_id'])
                        if operational(g) and g.get('reviewable') and g['status'] == 'OPEN'
                        and g['type'] not in {'historical_conflict','revision_conflict','ai_review'} else g for g in page['gaps']]
        quality['state_revision_applied'] = True
    return refresh_state(page)
