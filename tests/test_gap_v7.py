"""Calendar conflict recovery must not change any event or original evidence."""
from copy import deepcopy

import pytest

from core.semantic.ai_quality import reassess
from test_gap_v6 import row_page, states


def conflict_page():
    page, decisions = row_page(spatial=True)
    view = page['integration_context']
    view['row_dates']['L'] = dict(date='2020-10-12', day=12, weekday_mismatch=True)
    view['targets']['0']['evidence'].update(time='08:15', direction='E',
                                            reason='error_day_weekday_mismatch')
    page['gaps'][1]['anchor'] = dict(layout_revision=page['geometry']['layout_revision'],
                                     boxes=[[.14, .10, .26, .112]])
    return page, decisions


def test_wrong_parser_month_is_overridden_and_revocable():
    page, decisions = conflict_page()
    before = deepcopy(page)
    reassess(page, decisions)
    assert states(page) == ['COVERED', 'COVERED']
    assert page['gaps'][1]['resolution_method'] == 'ai_spatial_calendar_override'
    assert page['gaps'][0]['resolution_method'] == 'ai_calendar_row_override'
    assert all(page[k] == before[k] for k in ('entities', 'integration_context', 'ai_review'))
    saved = deepcopy(page)
    reassess(page, decisions)
    assert page == saved
    reassess(page, [])
    assert states(page) == ['OPEN', 'OPEN']


@pytest.mark.parametrize('case', ['wrong_position', 'wrong_day', 'wrong_direction', 'no_date', 'revoked'])
def test_bad_calendar_witness_stays_open(case):
    page, decisions = conflict_page()
    event = page['entities'][0]
    view = page['integration_context']
    if case == 'wrong_position':
        event['ai_evidence']['reported_bbox'] = [.15, .4, .25, .41]
    elif case == 'wrong_day':
        view['row_dates']['L']['day'] = 13
    elif case == 'wrong_direction':
        view['targets']['0']['evidence']['direction'] = 'U'
    elif case == 'no_date':
        event['ai_evidence'].pop('observed_date')
    elif case == 'revoked':
        decisions[0]['action'] = 'global_conflict'
    reassess(page, decisions)
    assert states(page) == ['OPEN', 'OPEN']


def test_multiple_explicit_periods_do_not_block_spatial_override():
    page, decisions = conflict_page()
    page['ai_review']['observations'] = [
        dict(type='period', value='2020-10'), dict(type='period', value='2020-11')]
    reassess(page, decisions)
    assert states(page) == ['COVERED', 'COVERED']


def test_empty_page_period_does_not_block_independent_punch():
    page, decisions = conflict_page()
    page['integration_context']['targets']['month'] = dict(kind='period')
    page['gaps'].append(dict(gap_id='month', integration_target='month',
                            type='unresolved_period', status='OPEN', reviewable=True, depends_on=[]))
    for g in page['gaps'][:2]:
        g['depends_on'].append('month')
    reassess(page, decisions)
    assert states(page) == ['COVERED', 'COVERED', 'OPEN']
