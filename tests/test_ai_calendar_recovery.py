"""Synthetic evidence only: recover dates conservatively, without changing source."""
from copy import deepcopy

from core.integration.ai_calendar_recovery import CalendarRecovery
from core.integration.ai_review_matching import candidates
from core.integration.spatial_reconciliation import PDF
from core.semantic.anchors import geometry
from test_gap_v4 import punch


def observation(day=None, box=None):
    return dict(type='event', day=day, date=None, time='08:00', direction='E',
                spatial_anchor=dict(coordinate_space=PDF, boxes=[box] if box else [], point=None))


def fixture():
    layout = dict(width=100, height=100, rotation_ccw=0, words=[], lines=[
        dict(line_id='a', bbox=[0, 20, 90, 25], text='12 08:00'),
        dict(line_id='b', bbox=[0, 30, 90, 35], text='13 08:00')])
    page = dict(entities=[], geometry=geometry(layout))
    view = dict(spatial_context=layout, row_dates={
        'a': dict(day=12, dow='GI'), 'b': dict(day=13, dow='VE')},
        date_evidence=[dict(line_id='a', day=12, raw_date='2020-11-12'),
                       dict(line_id='b', day=13, raw_date='2020-11-13')])
    return page, view


def test_recover_period_and_day_without_mutating_sources():
    page, view = fixture()
    before = deepcopy((page, view))
    item = observation(12)
    assert CalendarRecovery(page, [item], view).resolve(item) == ('2020-11-12', 'corroborated_page_period')
    item = observation(box=[.4,.205,.5,.24])
    assert CalendarRecovery(page, [item], view).resolve(item) == ('2020-11-12', 'documentary_row_date')
    assert (page, view) == before


def test_conflicting_months_and_weekdays_remain_unresolved_without_position():
    page, view = fixture()
    view['date_evidence'][1]['raw_date'] = '2020-12-13'
    view['row_dates']['b']['dow'] = 'DO'
    item = observation(12)
    assert CalendarRecovery(page, [item], view).resolve(item)[0] is None
    item = observation(box=[.4,.205,.5,.24])
    assert CalendarRecovery(page, [item], view).resolve(item)[0] == '2020-11-12'
    page['geometry']['layout_revision'] = 'wrong'
    assert CalendarRecovery(page, [item], view).resolve(item)[0] is None


def test_recovered_date_never_moves_other_month_by_clock_alone():
    event = punch('other', 12, '08:00', 'E')
    item = observation(12)
    found, method = candidates(item, '2020-12-12', [event], {}, spatial_only=True)
    assert found == [] and method == 'new_event'


def test_print_date_is_not_attendance_month():
    page, view = fixture()
    view['date_evidence'] = []
    view['row_dates'] = {}
    view['spatial_context']['lines'].append(dict(line_id='print', text='Data e ora stampa 01/11/2020',
                                                bbox=[0, 0, 90, 5]))
    page['geometry'] = geometry(view['spatial_context'])
    item = observation(12)
    assert CalendarRecovery(page, [item], view).resolve(item)[0] is None


def test_bracketed_period_requires_all_observed_weekdays():
    from datetime import date
    from core.parsing import calendar_dow
    from core.integration.ai_calendar_recovery import adjacent_period
    records = [dict(page_ref=str(n), page_record=dict(page_no=n, source_file_id='doc',
                    source_employee='person')) for n in (1, 2, 3)]
    entries = {'1': [dict(type='period', value='2020-11')],
               '3': [dict(type='period', value='2020-11')]}
    month = adjacent_period(records, 1, entries)
    assert month == '2020-11'
    page, view = fixture()
    view['date_evidence'] = []
    view['row_dates'] = {str(d): dict(day=d, dow=calendar_dow(date(2020,11,d))) for d in range(10, 15)}
    item = observation(12)
    assert CalendarRecovery(page, [item], view, month).resolve(item) == ('2020-11-12', 'adjacent_period_weekday')
    assert CalendarRecovery(page, [observation(30)], view, month).resolve(observation(30))[0] is None
    entries['3'][0]['value'] = '2020-12'
    assert adjacent_period(records, 1, entries) is None


def test_sparse_dates_do_not_supply_unverified_days():
    page, view = fixture()
    item = observation(30)
    assert CalendarRecovery(page, [item], view).resolve(item)[0] is None
