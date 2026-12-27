from collections import Counter
import copy
import time
import pytest

from core.tools.coverage_obligations_fast import exact_page_cache, accelerate_analyze
from core.workspace import coverage_obligations as cov
from core.workspace import analysis_request_recovery as adapter
from core.workspace import analyze_documents as analysis


def fixture(n=80):
    words=[]
    for i in range(n):
        x=(i%10)*8+2;y=(i//10)*8+2
        words.append(dict(word_index=i,line_id=f'l{i//10}',text='E07:30',confidence=30,
                          x0=x,y0=y,x1=x+4,y1=y+3))
    layout=dict(width=100,height=max(100,n//10*8+5),words=words)
    page=dict(integration_context={'spatial_context':layout},
              quality={'functional_state':'READY'},page_record={'quality_state':'READY'},
              diagnostics={'signals':{}},gaps=[])
    candidates=[]
    for w in words:
        candidates.append(dict(kind='OCR_TOKEN_RECOVERY',word_indices=[w['word_index']],
            bbox=adapter.norm_bbox(w,layout),line_id=w['line_id'],text=w['text'],ocr_confidence=w['confidence'],
            disposition={'priority':'HIGH'}))
    return page,layout,candidates


def test_cache_exact_decide_parity_all_routes_and_same_bytes():
    page,layout,candidates=fixture()
    queries=[(c,None) for c in candidates]
    queries.extend([
        (dict(candidates[0],disposition={'covered':True}),None),
        (dict(candidates[0],disposition={'event_ids':['e']}),None),
        (dict(candidates[0],word_indices=[999]),None),
        (dict(candidates[0],ocr_confidence=99),None),
        (dict(candidates[0],kind='qualified_punch'),None),
        (None,{'kind':'expected_punch_lane','status':'NO_TOKEN_FOUND_IN_FROZEN_OCR',
               'row_id':'row','lane_id':'lane','expected_date':'2016-01-01','search_bbox':[.9,.9,.95,.95]}),
        (None,{'kind':'expected_punch_lane','status':'NO_TOKEN_FOUND_IN_FROZEN_OCR',
               'row_id':'row','lane_id':'lane','expected_date':'2016-01-01','search_bbox':candidates[0]['bbox']}),
        (None,None),
    ])
    baseline=[adapter.decide(page,layout,{},c,s) for c,s in queries]
    old=adapter.ocr_recovery_policy.candidates
    stats=Counter()
    with exact_page_cache(page,{},stats):
        actual=[adapter.decide(page,layout,{},c,s) for c,s in queries]
    assert baseline==actual and cov.pack(baseline)==cov.pack(actual)
    assert {'LOCAL_OCR','HOLD_REPRESENTED','PARSER_RECHECK_ASSOCIATION','HOLD_CANDIDATE_GEOMETRY',
            'HOLD_OCR_POLICY_CHANGED','HOLD_SEMANTIC_QUALIFIER','CHECK_LOCAL_INK',
            'HOLD_EXISTING_TOKEN_OVERLAP','HOLD_UNBOUND_EMPTY_SLOT'}<=set(actual)
    assert stats['policy_candidates_computed']==1 and stats['policy_candidates_hits']>=len(candidates)-1
    assert stats['page_eligibility_computed']==1 and stats['word_bbox_hits']>0
    assert adapter.ocr_recovery_policy.candidates is old


def test_exact_extract_rebinds_distinct_layout_and_uses_bounded_manifest_cache(monkeypatch):
    page,layout,candidates=fixture(20)
    distinct=copy.deepcopy(layout);stats=Counter();seen=[]
    def fake_extract(db,row,cache):
        seen.append(cache)
        return None,page,distinct,{'page_sha':'same'}
    monkeypatch.setattr(analysis,'exact_page',fake_extract)
    monkeypatch.setattr(analysis.Workspace,'_revision',lambda _:3505)
    cache={}
    with exact_page_cache(page,cache,stats):
        _,_,got,_=analysis.exact_page(None,{'lot':'L'},{})
        result=[adapter.decide(page,got,{},c,None) for c in candidates]
    assert seen==[cache] and got is distinct
    assert len(result)==20 and set(result)=={'LOCAL_OCR'}
    assert stats['policy_candidates_computed']==1 and stats['policy_candidates_hits']==19


def test_cache_exception_and_restore(monkeypatch):
    page,layout,candidates=fixture()
    def bad(*_):raise ValueError('bad frozen evidence')
    monkeypatch.setattr(adapter.ocr_recovery_policy,'candidates',bad)
    with pytest.raises(ValueError,match='bad frozen evidence'):
        with exact_page_cache(page,{},Counter()):
            adapter.decide(page,layout,{},candidates[0],None)
    assert adapter.ocr_recovery_policy.candidates is bad


def test_parity_gate_aborts_not_canonical_hold(monkeypatch):
    page,_,_=fixture()
    original_candidates=adapter.ocr_recovery_policy.candidates
    def unstable(*_):
        # Runtime cache patch changes identity; simulate an unexpected drift.
        return [adapter.ocr_recovery_policy.candidates is original_candidates], 'digest'
    monkeypatch.setattr(cov,'analyze_items',unstable)
    with pytest.raises(RuntimeError,match='parity mismatch'):
        with accelerate_analyze(verify_pages=1):
            cov.analyze_items(None,None,{},None,page,{})
    assert cov.analyze_items is unstable


def test_parity_gate_passes_and_preserves_return(monkeypatch):
    page,_,_=fixture()
    original=lambda *_:([{'id':'one','proposal':'HOLD'}],'digest')
    monkeypatch.setattr(cov,'analyze_items',original)
    with accelerate_analyze(verify_pages=2) as stats:
        assert cov.analyze_items(None,None,{},None,page,{})==original()
        assert cov.analyze_items(None,None,{},None,page,{})==original()
        assert stats['parity_checked']==2
    assert cov.analyze_items is original
