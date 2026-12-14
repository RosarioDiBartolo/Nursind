"""Small deterministic Effective fixtures, with no operational inputs."""
from copy import deepcopy

from core.semantic.ai_quality import reassess
from core.semantic.gap_summary import summarize
from core.semantic.diagnostics import diagnostics_report


def punch(key, day, time, direction):
    date = f'2020-11-{day}'
    return dict(id=key, type='event', parent_id=None, anchor={}, provenance=dict(origin='ai_integration'),
                value=dict(date=date, event_ts=f'{date} {time}:00', event_kind=direction,
                           event_time_hhmm=time),
                ai_evidence=dict(observed_date=date, direction_method=dict(method='observed')))


def sample():
    targets = dict(start=dict(kind='event', line='L', evidence=dict(time='08:00', direction='E')),
                   end=dict(kind='event', line='L', evidence=dict(time='14:00', direction='U')),
                   date=dict(kind='date', line='L', evidence={}))
    gaps = [dict(gap_id=k, integration_target=k, type='unresolved_'+t['kind'],
                 reviewable=True, status='OPEN', depends_on=[] if k == 'date' else ['date'])
            for k, t in targets.items()]
    gaps.append(dict(gap_id='page', type='page_review', status='OPEN', reviewable=True))
    events = [punch('a', 12, '08:00', 'E'), punch('b', 12, '14:00', 'U'), punch('c', 13, '14:00', 'U')]
    view = dict(targets=targets, row_dates={}, validation={}, engine_conflicts=[],
                page=dict(quality_reasons='error_unresolved_movements'))
    page = dict(page_ref='p', page_record={}, quality=dict(parser='PARTIAL'), gaps=gaps,
                integration_context=view, entities=events)
    return page, [dict(entity_id=e['id'], action='added') for e in events]


def test_propagation_is_reversible_and_delivery_uses_residuals():
    page, decisions = sample()
    original = deepcopy(page)
    reassess(page, decisions)
    assert page['gaps'][1]['resolution_method'] == 'ai_propagated_date'
    assert page['gaps'][1]['resolved_by'] == ['b']
    assert page['quality']['effective_complete']
    assert page['entities'] == original['entities']
    assert page['integration_context'] == original['integration_context']
    docs = [dict(document_id='d', pages=[page])]
    assert summarize(docs)['delivery']['gaps'] == 0
    saved = deepcopy(page)
    reassess(page, decisions)
    assert saved == page
    reassess(page, decisions[1:])
    assert all(g['status'] == 'OPEN' for g in page['gaps'])
    assert summarize(docs)['delivery']['gaps'] == 3


def test_calendar_requires_explicit_observation_and_consistent_day():
    for mode in ('explicit', 'inferred', 'wrong_day', 'missing_date', 'validation'):
        page, decisions = sample()
        view = page['integration_context']
        view['row_dates']['L'] = dict(date='2020-11-12', weekday_mismatch=True)
        view['page']['quality_reasons'] = 'error_day_weekday_mismatch'
        if mode == 'inferred':
            page['entities'][0]['ai_evidence']['direction_method']['method'] = 'page_alternation'
        if mode == 'wrong_day':
            view['row_dates']['L']['day'] = 13
        if mode == 'missing_date':
            page['entities'][0]['ai_evidence'].pop('observed_date')
        if mode == 'validation':
            view['validation']['issues'] = ['unrelated']
        reassess(page, decisions)
        assert page['quality']['effective_complete'] == (mode == 'explicit'), mode
        if mode == 'explicit':
            report = diagnostics_report([page], dict(total_pages=1, gap_states={}))
            assert report['superseded_evidence'] == {'ai_superseded_conflict': 2, 'ai_verified_calendar': 1}
            assert report['reliability'] == {'unverified': 1}
            assert page['gaps'][2]['resolution_method'] == 'ai_verified_calendar'
            assert page['gaps'][0]['resolution_method'] == 'ai_superseded_conflict'
        elif mode != 'validation':
            assert page['gaps'][0]['status'] == 'OPEN'


def test_engine_alternatives_and_competing_witnesses():
    page, decisions = sample()
    view = page['integration_context']
    view['row_dates']['L'] = dict(date='2020-11-12')
    view['targets']['start']['evidence'] = dict(status='conflict', reason='engine_conflict',
        alternatives=[dict(time='08:00', direction='E'), dict(time='08:01', direction='E')])
    reassess(page, decisions)
    assert page['gaps'][0]['resolution_method'] == 'ai_superseded_conflict'
    page['entities'].append(punch('rival', 12, '08:01', 'E'))
    reassess(page, decisions)
    assert page['gaps'][0]['status'] == 'OPEN'


def test_no_line_requires_exact_date_and_unique_clock():
    page, decisions = sample()
    view = page['integration_context']
    view['targets']['start'] = dict(kind='event', evidence=dict(date='2020-11-12', time='08:00'))
    page['gaps'][0]['depends_on'] = []
    reassess(page, decisions)
    assert page['gaps'][0]['resolution_method'] == 'ai_semantic_match'
    assert page['gaps'][1]['status'] == 'OPEN'
    page['entities'].append(punch('rival', 12, '08:00', 'U'))
    reassess(page, decisions)
    assert page['gaps'][0]['status'] == 'OPEN'


def test_revised_clock_needs_audit_and_physical_identity():
    page, decisions = sample()
    view = page['integration_context']
    view['row_dates']['L'] = dict(date='2020-11-12')
    view['targets']['start']['evidence']['time'] = '08:01'
    event = page['entities'][0]
    event['attribute_provenance'] = dict(time=dict(origin='ai_integration',
                                                  previous_value='08:01', value='08:00'))
    reassess(page, decisions)
    assert page['gaps'][0]['status'] == 'OPEN'
    event['anchor']['line_ids'] = ['L']
    reassess(page, decisions)
    assert page['gaps'][0]['resolution_method'] == 'ai_revised_time'
    event['attribute_provenance']['time']['previous_value'] = '08:02'
    reassess(page, decisions)
    assert page['gaps'][0]['status'] == 'OPEN'


def test_unrelated_blockers_and_manual_state_survive_recovery():
    for mode in ('cycle', 'missing', 'manual', 'unknown', 'conflict'):
        page, decisions = sample()
        if mode in ('cycle', 'missing'):
            page['gaps'][2]['depends_on'] = ['end' if mode == 'cycle' else 'absent']
        elif mode == 'manual':
            page['quality']['state_history'] = [dict(operation='SET_PAGE_STATE', status='active',
                                                  value='PARTIAL', source_origin='manual_integration')]
        elif mode == 'unknown':
            page['integration_context']['page']['quality_reasons'] += ';unknown_error'
        else:
            decisions[0]['action'] = 'global_conflict'
        reassess(page, decisions)
        assert page['page_record']['review_required'], mode
        if mode in ('cycle', 'missing', 'conflict'):
            assert all(g['status'] == 'OPEN' for g in page['gaps']), mode
