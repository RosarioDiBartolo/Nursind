"""Focused negative and positive guards for classification shadow."""
from pathlib import Path
import sys
from types import SimpleNamespace
import pytest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'/'scripts'))
import audit_classification_shadow as shadow


def test_monotone_cells_are_support_not_synthetic_dates():
    assert shadow.monotone_length([2,3,20,5,7,8,1,12])==6
    assert shadow.monotone_length([5,5,5,2])==1


def word(text,x0,x1,y):
    return {'text':text,'x0':x0,'x1':x1,'y0':y,'y1':y+10}


def layout_fixture(monkeypatch, direction='both', right_side=False, title=True):
    text='RILEVAZIONE DEL MESE DI MAGGIO 2026' if title else 'Stampa del 20 maggio 2026'
    views=[SimpleNamespace(text=text,words=[],line_no=0),
           SimpleNamespace(text='Timbrature Giustificativi',words=[word('Giustificativi',250,300,30)],line_no=1)]
    for i in range(1,9):
        y=40+i*20
        views.append(SimpleNamespace(text=f'{i:02} E0745 U1513',line_no=i+1,
            words=[word(f'{i:02}',5,15,y)]))
    monkeypatch.setattr(shadow,'iter_preferred_lines',lambda _:views)
    def signals(line,*_):
        if line.line_no<=1:return []
        kinds=['E','U'] if direction=='both' else ['E']
        return [SimpleNamespace(event_kind=k,event_time_hhmm='07:45',source_bbox_x0=x,
            source_bbox_y0=50,source_bbox_x1=x+10,source_bbox_y1=60,
            source_word_start=j,source_word_end=j)
            for j,(k,x) in enumerate(zip(kinds,[300,330] if right_side else [30,60]))]
    monkeypatch.setattr(shadow,'explicit_signals',signals)
    return {'width':500,'height':800},text,{'page_year':2026,'page_month':5}


def test_positive_family_uses_exact_anchors_without_assigning_punch_dates(monkeypatch):
    l,text,pr=layout_fixture(monkeypatch)
    got=shadow.calendar_lane(l,text,pr)
    assert got['status']=='STRONG_LAYOUT_SYMPTOM'
    assert got['corroborating_numeric_cells']==8 and got['cooccurring_rows']==8
    assert all('date' not in a and 'day' not in a for a in got['clock_anchors'])


@pytest.mark.parametrize('kwargs',[{'direction':'E'},{'right_side':True},{'title':False}])
def test_one_direction_accounting_side_or_unproved_period_not_strong(monkeypatch,kwargs):
    l,text,pr=layout_fixture(monkeypatch,**kwargs)
    assert shadow.calendar_lane(l,text,pr)['status']!='STRONG_LAYOUT_SYMPTOM'


def test_administrative_negative_veto_and_no_classification_write(monkeypatch):
    page={'page_record':{'page_kind':'summary','rows_considered':0},
          'quality':{'functional_state':'REVIEW_REQUIRED'},
          'integration_context':{'spatial_context':{'lines':[{'text':'Totali'}],'words':[{}]}}}
    e={'relevance':'attendance','rows':[{}],'punches':[{}],'signals':{'administrative_terms':True}}
    monkeypatch.setattr(shadow,'analyze_page',lambda *_:e)
    monkeypatch.setattr(shadow,'calendar_lane',lambda *_:{'status':'STRONG_LAYOUT_SYMPTOM'})
    assert shadow.detect(page)['status']=='NO_POSITIVE_SIGNATURE'
    e['signals']['administrative_terms']=False
    result=shadow.detect(page)
    assert result['status']=='POTENTIAL_WRONG_CLASSIFICATION' and result['admission']=='NONE'
    assert page['page_record']['page_kind']=='summary'
    assert result['existing_classify_page_kind']=='summary'
    assert result['next_action']=='LOCAL_SOFTWARE_OR_EXISTING_EVIDENCE_ONLY'

def test_csv_period_strings_are_strictly_equivalent(monkeypatch):
    l,text,pr=layout_fixture(monkeypatch)
    assert shadow.calendar_lane(l,text,{'page_year':'2026','page_month':'5'})['status']=='STRONG_LAYOUT_SYMPTOM'
    result=shadow.calendar_lane(l,text,{'page_year':'2026','page_month':'6'})
    assert result['status']=='NOT_PROVED' and result['reason']=='PRINTED_PERIOD_MISMATCH'

def test_cli_modes_and_immutable_report(tmp_path, monkeypatch, capsys):
    import json
    report={'pages':[{'diagnostic':'private evidence'}], 'counts':{'POTENTIAL':1}, 'id':'example'}
    monkeypatch.setattr(shadow,'run',lambda *_:report)
    logs=[]
    monkeypatch.setattr(shadow,'setup_logging',lambda **kw:logs.append(kw))
    target=tmp_path/'report.json'
    args=['shadow','--revision','3505','--ledger','ledger.json','--dataset',
          'manifest.json','baseline.json','gold.json','--out',str(target)]
    monkeypatch.setattr(sys,'argv',args)
    assert shadow.main()==0
    assert 'private evidence' not in capsys.readouterr().out
    monkeypatch.setattr(sys,'argv',args+['--json','--verbose'])
    assert shadow.main()==0 and json.loads(capsys.readouterr().out)==report
    assert logs==[{'verbose':False},{'verbose':True}]
    report['id']='changed'
    with pytest.raises(ValueError,match='existing report differs'):
        shadow.main()
