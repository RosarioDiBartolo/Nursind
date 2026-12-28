from copy import deepcopy

import pytest
from PIL import Image, ImageDraw

from core.workspace.attendance_recovery import prepare_layout
from core.workspace.attendance_pairs import assess_pairs
from core.workspace.attendance_expectations import assess_pages
from core.shift_logic import PairsCloser
from test_structural_engines import document, reconcile, punches


def event(key, day, clock, direction):
    return dict(id=key, date=day, time=clock, direction=direction)


@pytest.mark.parametrize('day,clock,count', [('2024-03-01','08:00',1), ('2024-03-01','08:01',0),
                                           ('2024-02-29','20:00',0), ('2024-02-29','19:59',0)])
def test_pair_boundaries(day, clock, count):
    result = assess_pairs([event('e','2024-02-29','20:00','E'),event('u',day,clock,'U')])
    assert len(result['pairs']) == count
    assert result['paired'] + result['ambiguous'] + result['unmatched'] == 2
    assert PairsCloser().max_gap_hours == 16


def test_ambiguous_pairs_preserve_all_alternatives_and_duplicates():
    values = [event('e','2024-01-31','22:00','E'), event('alias','2024-01-31','22:00','E'),
              event('u','2024-02-01','06:00','U'), event('u2','2024-02-01','07:00','U')]
    result = assess_pairs(values)
    assert not result['pairs'] and result['ambiguous'] == 3
    assert result['occurrences'] == 4 and result['representatives'] == 3
    assert result['events'][0]['ids'] == ['e','alias']


def test_midnight_and_invalid_values():
    result = assess_pairs([event('e','2024-12-31','24:00','E'),event('u','2025-01-01','06:00','U'),
                           event('bad','2024-12-31','25:00','U')])
    assert result['pairs'][0]['minutes'] == 360
    assert result['invalid_ids'] == ['bad']


def test_truly_unpaired_entry_is_only_a_locator():
    result = assess_pairs([event('single','2024-06-01','08:00','E')])
    assert result['unmatched']==1 and result['pairs']==[]
    assert not result['coverage_complete_claimed']
    assert result['events'][0]['alternatives']==[]


def test_border_recovery_uses_existing_parser_without_mutating_source():
    d = document([[(10,'hata'),(80,'Timbrature')],
                  [(10,'|'),(20,'26'),(35,'sa'),(80,'E08:00'),(140,'U14:00')],
                  [(10,'|'),(20,'27'),(35,'do'),(80,'E08:00'),(140,'U14:00')]], title='Settembre 2020')
    before = deepcopy(d)
    layout, proof = prepare_layout(d['layout']['pages'][0])
    d['layout']['pages'][0] = layout
    d['document']['full_text'] = '\n'.join(l['text'] for l in layout['lines'])
    assert punches(reconcile(d)[1]) == [(26,'E','08:00'),(26,'U','14:00'),(27,'E','08:00'),(27,'U','14:00')]
    assert before['layout']['pages'][0]['lines'][2]['text'].startswith('|')
    assert len(proof['changes']) == 2


def test_isolated_border_and_clock_are_not_day_evidence():
    d = document([[(10,'|'),(20,'26'),(35,'sa'),(80,'E08:00')],
                  [(10,'|'),(20,'saldo'),(80,'U14:00')]])
    result, proof = prepare_layout(d['layout']['pages'][0])
    assert result == d['layout']['pages'][0] and not proof['changes']


def test_fused_clock_rechecks_pixels_instead_of_trusting_old_flag():
    layout = dict(width=300,height=160,words=[
        dict(word_index=0,text='01/01/2024',x0=10,x1=90,y0=20,y1=30),
        dict(word_index=1,text='Verso:',x0=220,x1=260,y0=20,y1=30),
        dict(word_index=2,text='ora:14:00',x0=150,x1=210,y0=80,y1=90,blank_date_cell=True)],lines=[])
    old = deepcopy(layout)
    with Image.new('RGB',(300,160),'white') as image:
        blank, _ = prepare_layout(layout,image)
        assert blank['words'][2]['blank_date_cell'] is True
        ImageDraw.Draw(image).rectangle((30,70,60,85),fill='black')
        ink, _ = prepare_layout(layout,image)
        assert ink['words'][2]['blank_date_cell'] is False
    assert layout == old and blank['words'][2]['text'] == 'ora:14:00'


def page(ref, days, *, person='person', parser='explicit_punches', period='2024-01'):
    return dict(page_ref=ref,page_record=dict(source_employee_id=person,parser_id=parser),
                integration_context=dict(period=period,spatial_context=dict(lines=[{'text':'Gennaio 2024'}]),
                row_dates={f'r{i}':dict(date=f'{period}-{day:02}') for i,day in enumerate(days)}),entities=[])


def test_month_combines_pages_but_does_not_claim_completeness():
    result = assess_pages([page('p1',range(1,26)),page('p2',range(26,32))])
    month, = result['months']
    assert month['represented'] == month['expected'] == 31
    assert month['refs'] == ['p1','p2'] and not month['coverage_complete_claimed']


def test_unknown_people_sparse_lists_and_conflicting_periods():
    result = assess_pages([page('p1',[1],person=None), page('p2',[2],person=None)])
    assert len(result['months']) == 2
    sparse = assess_pages([page('p1',[1,3],parser='movement_list')])['months'][0]
    assert sparse['days'][1]['status'] == 'NOT_DOCUMENTED'
    conflict = assess_pages([page('p1',[1],period='2024-02')])
    assert conflict['months'][0]['period_conflict']
