from copy import deepcopy

from core.workspace.attendance_period_evidence import assess_period
from test_structural_engines import document


def sample(extra=None):
    rows=[[(10,'Periodo')],[(10,'Gennaio')],[(10,'2024')],
          [(10,'1'),(30,'LU'),(80,'E08:00')],[(10,'2'),(30,'MA'),(80,'U14:00')],
          [(10,'3'),(30,'ME'),(80,'E08:00')],[(10,'4'),(30,'DO'),(80,'U14:00')]]
    if extra:
        rows.extend(extra)
    layout=document(rows)['layout']['pages'][0]
    return dict(integration_context=dict(page=dict(source_digest='a'*64),spatial_context=layout,
                row_dates={f'p1_l{i+3}':dict(day=i) for i in range(1,5)}),gaps=[])


def test_split_period_is_anchored_and_inconsistent_row_is_isolated():
    page=sample()
    before=deepcopy(page)
    result=assess_period(page)
    assert result['status']=='CANDIDATE' and result['suggested_period']=='2024-01'
    assert [r['status'] for r in result['rows']]==['CONSISTENT']*3+['HOLD']
    assert result['rows'][-1]['reason']=='row_date_conflict'
    assert len(result['witnesses'])==3
    assert result['date_evidence']=='printed_day_plus_printed_period'
    assert page==before and not result['coverage_complete_claimed']


def test_second_printed_period_or_missing_label_never_selects_calendar_guess():
    page=sample([[(10,'Mese')],[(10,'Febbraio')],[(10,'2024')]])
    assert assess_period(page)['reason']=='printed_period_ambiguous'
    page=sample()
    page['integration_context']['spatial_context']['words'][0]['text']='Stampa'
    assert assess_period(page)['suggested_period'] is None


def test_source_anchor_ocr_quality_and_row_support_are_required():
    page=sample()
    page['integration_context']['page']['source_mismatch']=True
    assert assess_period(page)['reason']=='source_unbound'
    page=sample()
    page['gaps']=[dict(type='ocr_quality',status='OPEN',anchor=dict(word_indices=[1]))]
    assert assess_period(page)['suggested_period'] is None


def test_footer_period_with_intervening_total_and_border_is_not_a_full_date():
    page=sample()
    layout=document([[(10,'Totali'),(50,'mese'),(90,'settembre')],[(300,'160,15')],[(10,'2021'),(550,'|')]])['layout']['pages'][0]
    layout['words'][3].update(y0=16,y1=28)
    layout['words'][4].update(y0=32,y1=44)
    page['integration_context'].update(spatial_context=layout,row_dates={})
    result=assess_period(page)
    assert result['printed_period']=='2021-09'
    assert result['status']=='HOLD' and result['reason']=='insufficient_consistent_rows'
    assert result['suggested_period'] is None
    page=sample()
    del page['integration_context']['row_dates']['p1_l4']
    assert assess_period(page)['reason']=='insufficient_consistent_rows'
    page=sample()
    page['integration_context']['spatial_context']['words'][1]['y0']=500
    page['integration_context']['spatial_context']['words'][1]['y1']=512
    assert assess_period(page)['suggested_period'] is None
