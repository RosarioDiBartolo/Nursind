from copy import deepcopy

from core.integration.ai_adjacent_dates import adjacent_dates


def page(n, source='doc.json'):
    return dict(page_ref=f'{source}#p{n}', page_record=dict(page_no=n, parser_id='movement_list',
                source_doc_json=source), geometry={}, entities=[])


def event(i, time, direction, full, y):
    return dict(type='event', input_index=i, observation_id=f'o{i}', time=time, direction=direction,
                date=full, day=None, bbox=[.3,y,.4,y+.01])


def infer(rows, previous=None, before=None, following=None, after=None):
    current = page(2)
    original = dict(status='ok')
    by_page, originals = {}, {}
    for neighbor, entries in ((previous,before),(following,after)):
        if neighbor is not None and entries is not None:
            by_page[neighbor['page_ref']] = entries
            originals[neighbor['page_ref']] = original
    snapshot = deepcopy((current,rows,previous,before,following,after))
    result = adjacent_dates(current, rows, original, previous, following, by_page, originals)
    assert (current,rows,previous,before,following,after) == snapshot
    return result


def test_same_day_and_unique_consecutive_day():
    rows = [event(1,'08:00','E','2020-11-12',.2),
            event(2,'14:00','U',None,.3),
            event(3,'16:00','E','2020-11-12',.4)]
    assert infer(rows)[2][:2] == ('2020-11-12','adjacent_movements')
    rows[2].update(date='2020-11-13',time='07:30')
    assert infer(rows)[2][0] == '2020-11-12'
    rows[2]['time']='15:00'
    assert infer(rows) == {}  # Both days remain possible.
    rows[2]['date']='2020-11-15'
    assert infer(rows) == {}


def test_leading_exit_recovers_previous_page_even_at_month_boundary():
    rows = [event(1,'20:06','U',None,.02), event(2,'07:30','E','2020-12-01',.07)]
    before = [event(4,'14:00','E','2020-11-30',.93)]
    result = infer(rows,page(1),before)
    assert result[1][:2] == ('2020-11-30','adjacent_page_movements')
    assert result[1][2]['previous']['page_ref'] == 'doc.json#p1'
    assert infer(rows,page(1,'other.json'),before) == {}
    assert infer(rows,page(0),before) == {}
    rows[0]['bbox']=[.3,.3,.4,.31]
    assert infer(rows,page(1),before) == {}


def test_trailing_entry_can_use_following_page():
    rows = [event(1,'20:00','U','2020-11-12',.8), event(2,'07:00','E',None,.93)]
    after = [event(3,'14:00','U','2020-11-13',.03)]
    assert infer(rows,following=page(3),after=after)[2][0] == '2020-11-13'


def test_no_chaining_or_inferred_direction():
    rows = [event(1,'08:00','E','2020-11-12',.2),
            event(2,'10:00','U',None,.3),event(3,'11:00','E',None,.4),
            event(4,'14:00','U','2020-11-12',.5)]
    assert infer(rows) == {}
    rows.pop(2)
    current = page(2)
    original = dict(status='ok',metadata={'direction_inference':{'events':[{'input_index':2}]}})
    assert adjacent_dates(current,rows,original,None,None,{}, {}) == {}


def test_previous_page_can_supply_canonical_terminal_entry():
    prior = page(1)
    prior['entities'] = [dict(id='entry',type='event',value=dict(event_ts='2020-11-30 14:00:00',
        date='2020-11-30',event_time_hhmm='14:00',event_kind='E'),
        anchor=dict(boxes=[[.3,.93,.4,.94]]))]
    rows = [event(1,'20:06','U',None,.02), event(2,'07:30','E','2020-12-01',.07)]
    assert infer(rows,prior)[1][2]['previous']['entity_id'] == 'entry'
    prior['entities'].append(dict(id='other',type='event',value=dict(event_time_hhmm='19:00',
        event_kind='U'),anchor=dict(boxes=[])))
    assert infer(rows,prior) == {}


def test_inconsistent_reading_order_is_not_a_calendar_proof():
    rows = [event(1,'08:00','E','2020-11-12',.2),
            event(2,'14:00','U',None,.3),
            event(3,'16:00','E','2020-11-12',.4),
            event(4,'09:00','U','2020-11-11',.5)]
    assert infer(rows) == {}


def test_year_boundary_unique_overnight_and_ambiguous_dates():
    rows = [event(1,'22:00','E','2025-12-31',.2),
            event(2,'06:00','U',None,.3),
            event(3,'08:00','E','2026-01-01',.4)]
    assert infer(rows)[2][0] == '2026-01-01'
    rows[0]['time']='05:00'
    assert infer(rows) == {}  # Both years could contain 06:00.
    rows[0]['time']='22:00'
    rows[1]['time']='24:00'
    assert infer(rows) == {}


def test_excludes_non_movement_rotated_and_overlapping_evidence():
    rows = [event(1,'08:00','E','2025-12-03',.2),
            event(2,'14:00','U',None,.3),
            event(3,'16:00','E','2025-12-03',.4)]
    current = page(2)
    original = dict(status='ok')
    current['page_record']['parser_id']='column_punches'
    assert adjacent_dates(current,rows,original,None,None,{}, {}) == {}
    current['page_record']['parser_id']='movement_list'
    current['geometry']['rotation_ccw']=90
    assert adjacent_dates(current,rows,original,None,None,{}, {}) == {}
    current['geometry']={}
    rows[1]['bbox']=[.3,.205,.4,.32]
    assert adjacent_dates(current,rows,original,None,None,{}, {}) == {}
    rows[1]['bbox']=[.3,.3,.4,.31]
    rows[2]['date']='2025-12-05'
    assert adjacent_dates(current,rows,original,None,None,{}, {}) == {}


def test_does_not_duplicate_neighbor_observation_or_override_known_day():
    rows = [event(1,'08:00','E','2025-12-03',.2),
            event(2,'14:00','U',None,.3),
            event(3,'16:00','E','2025-12-03',.4)]
    assert infer(rows)[2][0] == '2025-12-03'
    duplicate = [event(4,'14:00','U','2025-12-03',.03)]
    assert infer(rows,following=page(3),after=duplicate) == {}
    rows[1]['day']=3
    assert infer(rows) == {}
