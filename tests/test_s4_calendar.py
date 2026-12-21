"""Documentary calendar replay keeps original evidence and requires physical witnesses."""
from copy import deepcopy
from datetime import date

import pytest

from core.integration.revision_values import event_attributes
from core.parsing import calendar_dow
from core.semantic.convert import build_page
from core.semantic.publication import read_documents
from core.workspace.composition import Profile, compose
from test_semantic_pipeline import publish, publish_parsed


@pytest.fixture
def calendar_case(tmp_path):
    publish(tmp_path)
    parsed = publish_parsed(tmp_path)
    doc, = read_documents(tmp_path, 'parsed')
    original, = doc['pages']
    view = deepcopy(original['integration_context'])
    layout = view['spatial_context']
    layout['words'][0]['text'] = '12/11/2020'
    layout['words'].append(dict(layout['words'][0], word_index=40, text='13/11/2020', y0=31, y1=36))
    layout['lines'].append(dict(line_id='l2', word_indices=[40], text='13/11/2020', x0=2, x1=10, y0=31, y1=36))
    witnesses = [dict(line_id='l1', raw_date='2020-11-12', word_indices=[10], day=12),
                 dict(line_id='l2', raw_date='2020-11-13', word_indices=[40], day=13)]
    for w in witnesses:
        w['dow'] = calendar_dow(date.fromisoformat(w['raw_date']))
    rows = {w['line_id']: dict(w, weekday_mismatch=True, date=f"2020-10-{w['day']}") for w in witnesses}
    view.update(period='2020-10', date_evidence=witnesses, protected_events=[], row_dates=rows,
                period_evidence=dict(anchors=[dict(word_indices=[10])]))
    view['targets'] = {
        'period:page': dict(kind='period'),
        'date:row': dict(kind='date', line='l1', evidence=dict(line_id='l1', word_indices=[10])),
        'event:clock': dict(kind='event', line='l1', evidence=dict(line_id='l1', word_indices=[30],
                            time='14:00', direction='U', reason='error_day_weekday_mismatch')),
    }
    record = dict(original['page_record'], page_year='2020', page_month='10',
                  quality_reasons='error_day_weekday_mismatch', events_extracted='0')
    view['page'] = dict(view['page'], quality_state='PARTIAL', quality_reasons=record['quality_reasons'])
    page = build_page(record, dict(rows=list(rows.values()), row_dates=list(rows.values()),
                                   row_date_evidence=witnesses), [], layout, {}, view)
    page['integration_context'] = view
    doc['pages'] = [page]
    return doc, parsed


def test_documentary_calendar_recovers_only_anchored_punch_and_can_roll_back(calendar_case):
    doc, parsed = calendar_case
    original = deepcopy(doc)
    result = compose([doc], parsed, [])
    page, = result['documents'][0]['pages']
    event, = [e for e in page['entities'] if e['type']=='event']
    assert event_attributes(event)['date'] == '2020-11-12'
    assert event_attributes(event)['time'] == '14:00'
    assert page['integration_context']['period'] == '2020-11'
    assert page['quality']['calendar_recovery']['original'] == '2020-10'
    assert page['quality']['calendar_recovery']['events'] == [event['id']]
    assert {g['type'] for g in page['gaps'] if g['status']=='RESOLVED'} >= {
        'unresolved_period', 'unresolved_date', 'unresolved_event'
    }
    assert {g['gap_id'] for g in page['gaps']} >= {g['gap_id'] for g in original['pages'][0]['gaps']}
    assert compose([doc], parsed, []) == result
    assert doc == original
    rolled_back = compose([doc], parsed, [], Profile(period_recovery=False))
    assert rolled_back['report']['ready_events'] == 0
    assert rolled_back['documents'][0]['pages'][0]['integration_context']['period'] == '2020-10'


@pytest.mark.parametrize('case', ['ambiguous', 'missing_anchor', 'unrelated_dependency', 'wrong_clock'])
def test_documentary_calendar_leaves_unproven_punch_open(calendar_case, case):
    doc, parsed = calendar_case
    page, = doc['pages']
    view = page['integration_context']
    if case=='ambiguous':
        view['date_evidence'].append(dict(line_id='l3', raw_date='2021-11-13', word_indices=[41]))
    elif case=='missing_anchor':
        view['date_evidence'][1]['word_indices'] = [999]
    elif case=='unrelated_dependency':
        next(g for g in page['gaps'] if g['type']=='unresolved_event')['depends_on'] = ['unavailable']
    elif case=='wrong_clock':
        view['targets']['event:clock']['evidence']['time'] = '14:05'
    result = compose([doc], parsed, [])
    assert result['report']['ready_events'] == 0
    assert result['documents'][0]['pages'][0]['integration_context']['period'] == '2020-10'


@pytest.mark.parametrize('day, expected', [('2020-11-12', 2), ('2020-10-12', 1)])
def test_documentary_calendar_preserves_existing_ready_punches(calendar_case, tmp_path, day, expected):
    doc, parsed = calendar_case
    page, = doc['pages']
    original, = read_documents(tmp_path, 'parsed')
    existing = deepcopy(next(e for e in original['pages'][0]['entities'] if e['type']=='event'))
    existing['value']['event_ts'] = f'{day} 07:30:00'
    page['entities'].append(existing)
    result = compose([doc], parsed, [])
    assert result['report']['ready_events'] == expected
    output, = result['documents'][0]['pages']
    assert existing in output['entities']
