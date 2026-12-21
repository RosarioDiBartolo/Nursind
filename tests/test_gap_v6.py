"""Regression fixtures for page-local v6 row proofs."""
from copy import deepcopy

import pytest

from core.semantic.ai_quality import reassess, POLICY
from core.semantic.anchors import geometry
from core.semantic.gap_summary import summarize
from test_gap_v4 import punch, sample


def row_page(clocks=('08:15',), *, spatial=False):
    page, _ = sample()
    page['page_record']['parser_id'] = 'movement_list'
    view = page['integration_context']
    view['targets'] = {'date': dict(kind='date', line='L', evidence={})}
    page['gaps'] = [dict(gap_id='date', integration_target='date', type='unresolved_date',
                         reviewable=True, status='OPEN', depends_on=[])]
    for i, clock in enumerate(clocks):
        key = str(i)
        view['targets'][key] = dict(kind='event', line='L', evidence=dict(
            kind='movement_record', text='ora: ' + clock, status='unresolved'))
        page['gaps'].append(dict(gap_id=key, integration_target=key, type='unresolved_event',
                                 reviewable=True, status='OPEN', depends_on=['date']))
    page['entities'] = [punch(str(i), 12, clock, 'E' if i == 0 else 'U')
                        for i, clock in enumerate(clocks)]
    page['ai_review'] = dict(status='ok', observations=[])
    if spatial:
        layout = dict(width=1000, height=1000, rotation_ccw=0, lines=[
            dict(line_id='L', text='ora: '+clocks[0], bbox=[100, 100, 400, 112])], words=[])
        view['spatial_context'] = layout
        page['geometry'] = geometry(layout)
        page['entities'][0]['ai_evidence']['reported_bbox'] = [.15, .101, .25, .111]
    return page, [dict(entity_id=e['id'], action='added') for e in page['entities']]


def states(page):
    return [g['status'] for g in page['gaps']]


def test_spatial_clock_only_recovery_and_revocation():
    page, decisions = row_page(spatial=True)
    before = deepcopy(page)
    reassess(page, decisions)
    assert page['quality']['gap_policy'] == POLICY
    assert states(page) == ['COVERED', 'COVERED']
    assert page['gaps'][1]['resolution_method'] == 'ai_row_spatial'
    assert page['gaps'][1]['row_proof']['date'] == '2020-11-12'
    assert all(page[k] == before[k] for k in ('entities', 'integration_context', 'ai_review'))
    saved = deepcopy(page)
    reassess(page, decisions)
    assert page == saved
    assert summarize([dict(document_id='d', pages=[page])])['delivery']['gaps'] == 0
    reassess(page, [])
    assert states(page) == ['OPEN', 'OPEN']
    assert all('row_proof' not in g for g in page['gaps'])


@pytest.mark.parametrize('case', ['no_position', 'wrong_position', 'stale_layout', 'wrong_date',
                                 'wrong_direction', 'inferred', 'revoked', 'duplicate', 'competing_row'])
def test_unproven_single_clock_stays_open(case):
    page, decisions = row_page(spatial=True)
    event = page['entities'][0]
    view = page['integration_context']
    if case == 'no_position':
        event['ai_evidence'].pop('reported_bbox')
    elif case == 'wrong_position':
        event['ai_evidence']['reported_bbox'] = [.15, .4, .25, .41]
    elif case == 'stale_layout':
        page['geometry']['layout_revision'] = 'stale'
    elif case == 'wrong_date':
        view['row_dates']['L'] = dict(date='2020-11-13')
    elif case == 'wrong_direction':
        view['targets']['0']['evidence']['direction'] = 'U'
    elif case == 'inferred':
        event['ai_evidence']['direction_method']['method'] = 'page_alternation'
    elif case == 'revoked':
        decisions[0]['action'] = 'global_conflict'
    elif case == 'duplicate':
        page['entities'].append(punch('rival', 12, '08:15', 'E'))
    elif case == 'competing_row':
        view['targets']['rival'] = dict(view['targets']['0'], line='OTHER')
        page['gaps'].append(dict(page['gaps'][1], gap_id='rival', integration_target='rival'))
    reassess(page, decisions)
    assert states(page)[:2] == ['OPEN', 'OPEN']


def test_joint_clocks_have_one_common_day_without_bbox():
    page, decisions = row_page(('08:15', '14:35'))
    page['entities'].extend([punch('other-a', 13, '08:15', 'E'),
                             punch('other-b', 14, '14:35', 'U')])
    reassess(page, decisions)
    assert states(page) == ['COVERED'] * 3
    assert page['gaps'][0]['resolved_by'] == ['0', '1']
    assert all(g['row_proof']['date'] == '2020-11-12' for g in page['gaps'])
    page['entities'].append(punch('other-c', 13, '14:35', 'U'))
    reassess(page, decisions)
    assert states(page) == ['OPEN'] * 3


def test_multiple_clocks_in_one_record_require_all_witnesses():
    page, decisions = row_page(('08:15', '14:35'))
    page['integration_context']['targets']['0']['evidence']['text'] = '08:15 14:35'
    del page['integration_context']['targets']['1']
    page['gaps'].pop()
    reassess(page, decisions)
    assert page['gaps'][1]['resolved_by'] == ['0', '1']
    page['entities'].pop()
    reassess(page, decisions)
    assert states(page) == ['OPEN', 'OPEN']


def test_alias_of_whole_record_and_clock_token():
    page, decisions = row_page(spatial=True)
    page['integration_context']['targets']['alias'] = dict(kind='event', line='L',
        evidence=dict(kind='punch_candidate', time='08:15', word_index=2))
    page['gaps'].append(dict(page['gaps'][1], gap_id='alias', integration_target='alias'))
    reassess(page, decisions)
    assert states(page) == ['COVERED'] * 3
    assert page['gaps'][2]['resolution_method'] == 'ai_row_alias'
    page['integration_context']['targets']['alias']['evidence']['kind'] = 'movement_record'
    reassess(page, decisions)
    assert page['gaps'][2]['status'] == 'OPEN'


def test_expected_slot_not_covered_by_row_date():
    page, decisions = row_page(spatial=True)
    page['integration_context']['targets']['expected'] = dict(kind='event', line='L',
        direction='U', evidence=dict(text='ora: 08:15'))
    page['gaps'].append(dict(page['gaps'][1], gap_id='expected', integration_target='expected'))
    reassess(page, decisions)
    assert page['gaps'][-1]['status'] == 'OPEN'


def test_adjacent_date_fragment_requires_verified_layout_and_same_date():
    page, decisions = row_page(spatial=True)
    view = page['integration_context']
    layout = view['spatial_context']
    layout['lines'].insert(0, dict(line_id='D', text='12/11/2020', bbox=[100, 82, 250, 94]))
    page['geometry'] = geometry(layout)
    view['targets']['fragment'] = dict(kind='date', line='D',
        evidence=dict(kind='movement_record', text='12/11/2020', reason='movement record: printed date without clock'))
    page['gaps'].append(dict(page['gaps'][0], gap_id='fragment', integration_target='fragment'))
    reassess(page, decisions)
    assert page['gaps'][-1]['resolution_method'] == 'ai_row_fragment_date'
    layout['lines'].insert(1, dict(line_id='header', text='other', bbox=[100, 95, 250, 99]))
    page['geometry'] = geometry(layout)
    reassess(page, decisions)
    assert page['gaps'][-1]['status'] == 'OPEN'


def test_explicit_row_proof_can_stand_without_empty_period_but_not_cycle():
    page, decisions = row_page(spatial=True)
    page['integration_context']['targets']['month'] = dict(kind='period')
    page['gaps'].append(dict(gap_id='month', integration_target='month', type='unresolved_period',
                             reviewable=True, status='OPEN', depends_on=[]))
    for g in page['gaps'][:2]:
        g['depends_on'].append('month')
    reassess(page, decisions)
    assert states(page) == ['COVERED', 'COVERED', 'OPEN']
    page['gaps'][-1]['depends_on'] = ['date']
    reassess(page, decisions)
    assert states(page) == ['OPEN'] * 3


def test_partial_row_propagates_only_from_spatial_seed():
    page, decisions = row_page(('08:15', '14:35'), spatial=True)
    page['entities'].pop()
    reassess(page, decisions[:1])
    assert states(page) == ['COVERED', 'COVERED', 'OPEN']
    page['entities'][0]['ai_evidence'].pop('reported_bbox')
    reassess(page, decisions[:1])
    assert states(page) == ['OPEN'] * 3


def test_direction_fragment_requires_same_clock_and_documentary_direction():
    page, decisions = row_page(spatial=True)
    view = page['integration_context']
    layout = view['spatial_context']
    layout['lines'].append(dict(line_id='D', text='verso: entrata', bbox=[150, 118, 300, 130]))
    page['geometry'] = geometry(layout)
    view['targets']['fragment'] = dict(kind='event', line='D',
        evidence=dict(kind='movement_record', text='verso: entrata', reason='verso senza ora associata'))
    page['gaps'].append(dict(page['gaps'][1], gap_id='fragment', integration_target='fragment'))
    reassess(page, decisions)
    assert page['gaps'][-1]['resolution_method'] == 'ai_row_fragment_direction'
    layout['lines'][-1]['text'] = 'verso: uscita'
    view['targets']['fragment']['evidence']['text'] = 'verso: uscita'
    page['geometry'] = geometry(layout)
    reassess(page, decisions)
    assert page['gaps'][-1]['status'] == 'OPEN'


def test_competing_explicit_period_blocks_new_row_proofs():
    page, decisions = row_page(spatial=True)
    page['ai_review']['observations'].append(dict(type='period', value='2020-12'))
    reassess(page, decisions)
    assert states(page) == ['OPEN', 'OPEN']


def test_aliases_with_distinct_tokens_do_not_share_witness():
    page, decisions = row_page(spatial=True)
    page['gaps'][1]['anchor'] = dict(word_indices=[1])
    page['gaps'].append(dict(page['gaps'][1], gap_id='alias', anchor=dict(word_indices=[2])))
    reassess(page, decisions)
    assert states(page) == ['OPEN'] * 3
