from collections import Counter
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'/'scripts'))
import rank_targeted_f3_pages as rank


def test_literal_occurrence_multiplicity_and_no_arbitrary_duplicate(monkeypatch):
    context={i:dict(printed_period='2016-02',printed_day_cell='03') for i in range(3)}
    monkeypatch.setattr(rank,'clock_context_index',lambda *_:context)
    words=[dict(word_index=i,text='E07:18' if i<2 else '60650',confidence=30,
                line_id='line',x0=10+i*20,y0=10,x1=25+i*20,y1=16) for i in range(3)]
    page=dict(integration_context={'spatial_context':{'words':words}},entities=[])
    parsed=Counter({('2016-02-03','07:18','E'):1})
    c,findings,ambiguous=rank.contextual_candidates(page,parsed)
    assert c['candidate_parser_missing']==1 and c['candidate_effective_only_missing']==1
    assert len(findings)==1 and findings[0]['multiplicity']==2
    assert findings[0]['physical_attribution']=='DUPLICATE_HYPOTHESIS'
    assert len(ambiguous)==1 and ambiguous[0]['action'].startswith('LOCAL_OCR_ONLY_IF')
    assert all(f['confirmed'] is False for f in findings)


def test_current_effective_candidate_is_not_counted_missing(monkeypatch):
    monkeypatch.setattr(rank,'clock_context_index',lambda *_:{1:dict(printed_period='2020-03',printed_day_cell='12')})
    monkeypatch.setattr(rank,'event_attributes',lambda *_:{'date':'2020-03-12','time':'06:45','direction':'E'})
    word=dict(word_index=1,text='E06:45',confidence=90,line_id='L',x0=10,y0=10,x1=25,y1=16)
    page=dict(integration_context={'spatial_context':{'words':[word]}},entities=[{'type':'event'}])
    c,findings,ambiguous=rank.contextual_candidates(page,Counter())
    assert c['already_effective']==1 and not findings and not ambiguous
