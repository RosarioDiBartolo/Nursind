"""Regression cases for calendar-only coverage and punch identity."""
from copy import deepcopy
from datetime import date

import pytest

from core.parsing import calendar_dow
from core.semantic.ai_quality import reassess
from core.semantic.diagnostics import diagnose
from core.semantic.gap_summary import summarize
from test_gap_v4 import sample


def calendar_page():
    page, decisions = sample()
    page['ai_review'] = dict(status='ok', observations=[dict(type='period', value='2020-11')])
    view = page['integration_context']
    for n in range(1, 16):
        line = 'L' if n == 12 else str(n)
        view['row_dates'][line] = dict(day=n, date=f'2020-10-{n:02}',
                                       dow=calendar_dow(date(2020, 11, n)), weekday_mismatch=True)
    view['targets']['date']['evidence'] = dict(view['row_dates']['L'])
    view['page']['quality_reasons'] = 'error_day_weekday_mismatch'
    page['entities'].append(dict(type='daily_row', id='row', value=dict(line='L'),
                                 anchor={}, provenance=dict(origin='parser')))
    return page, decisions


def test_calendar_recovers_two_punches_and_page_without_changing_originals():
    page, decisions = calendar_page()
    before = deepcopy(page)
    reassess(page, decisions)
    assert page['quality']['effective_complete']
    assert [g['resolution_method'] for g in page['gaps']] == [
        'ai_calendar_event', 'ai_calendar_event', 'ai_calendar_date', 'page_quality']
    assert [g['resolved_by'] for g in page['gaps'][:2]] == [['a'], ['b']]
    assert page['gaps'][0]['calendar_proof']['effective_date'] == '2020-11-12'
    assert diagnose(page)[1]['superseded_evidence'] == {'ai_calendar_date': 1, 'ai_calendar_event': 2}
    assert summarize([dict(document_id='d', pages=[page])])['delivery']['gaps'] == 0
    assert all(page[k] == before[k] for k in ('entities', 'integration_context', 'ai_review'))
    saved = deepcopy(page)
    reassess(page, decisions)
    assert page == saved
    page['ai_review']['observations'].clear()
    reassess(page, decisions)
    assert all(g['status'] == 'OPEN' and 'calendar_proof' not in g for g in page['gaps'])


def test_date_alone_cannot_cover_punches():
    page, _ = calendar_page()
    page['entities'] = page['entities'][-1:]
    reassess(page, [])
    assert [g['status'] for g in page['gaps']] == ['OPEN', 'OPEN', 'COVERED', 'OPEN']
    assert page['gaps'][2]['resolved_by'] == ['row']
    assert page['page_record']['review_required']


@pytest.mark.parametrize('case', ['duplicate', 'period', 'weekday', 'sparse', 'manual', 'skipped', 'contrary'])
def test_unreliable_calendar_stays_open(case):
    page, decisions = calendar_page()
    rows = page['integration_context']['row_dates']
    if case == 'duplicate':
        rows['other'] = dict(rows['L'])
    elif case == 'period':
        page['ai_review']['observations'].append(dict(type='period', value='2020-09'))
    elif case == 'weekday':
        rows['L']['dow'] = 'LU'
    elif case == 'sparse':
        page['integration_context']['row_dates'] = {'L': rows['L']}
    elif case == 'manual':
        page['entity_revisions'] = [dict(status='conflicting')]
    elif case == 'skipped':
        page['ai_review']['status'] = 'skipped'
    else:
        page['entities'][2]['value']['source_line_id'] = 'L'
    reassess(page, decisions)
    assert all(g['status'] == 'OPEN' for g in page['gaps'])


def test_duplicate_witness_or_revoked_decision_keeps_event_open():
    page, decisions = calendar_page()
    page['entities'].append(dict(page['entities'][0], id='duplicate'))
    decisions[1]['action'] = 'global_conflict'
    reassess(page, decisions)
    assert [g['status'] for g in page['gaps']] == ['OPEN', 'OPEN', 'COVERED', 'OPEN']
