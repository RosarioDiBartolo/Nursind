from collections import defaultdict
import pymupdf
import pytest
from core.workspace import analysis_request_recovery as r
from core.pipeline.fingerprints import fingerprint


def test_atomic_candidate_and_no_token_requests():
    identity={'source_digest':'s','layout_revision':'l'}
    trace=defaultdict(list)
    candidate=dict(candidate_id='c',kind='OCR_TOKEN_RECOVERY',bbox=[.1,.1,.2,.2],word_indices=[1],reason='low_confidence')
    search=dict(search_id='q',kind='expected_punch_lane',status='NO_TOKEN_FOUND_IN_FROZEN_OCR',word_indices=[],search_bbox=[.5,.1,.6,.2],expected_date='2024-01-01',reason='empty')
    trace['candidates']=[candidate];trace['searches']=[[search]]
    request=r.atomic_requests(trace,identity)
    assert len(request)==2
    assert request[0][0]['state']=='DERIVED_ATOMIC_POLICY_CANDIDATE'
    assert request[1][0]['state']=='DERIVED_NO_TOKEN_INK_CHECK'
    trace['recovery_request']=[dict(request_id='bad',source_digest='s',layout_revision='l',bbox=[.1,.1,.2,.2],word_indices=[1])]
    with pytest.raises(ValueError):r.atomic_requests(trace,identity)


def test_blank_crop_never_proves_absence():
    with pymupdf.open() as doc:
        page=doc.new_page(width=200,height=200)
        layout={'width':200,'height':200,'rotation_ccw':0}
        result=r.crop_check(page,layout,[50,50,100,65])
        assert result['glyph_like_ink'] is False
        assert result['scope']=='not_proof_of_absence'


def test_identity_and_candidate_decision(monkeypatch):
    monkeypatch.setattr(r,'page_eligibility',lambda *_:None)
    w=dict(word_index=1,line_id='a',text='E19:55',confidence=30,x0=10,y0=10,x1=20,y1=20)
    layout=dict(width=100,height=100,words=[w])
    c=dict(candidate_id='c',kind='OCR_TOKEN_RECOVERY',word_indices=[1],bbox=[.1,.1,.2,.2],line_id='a',text='E19:55',ocr_confidence=30)
    assert r.decide({},layout,{},c,None)=='LOCAL_OCR'
    c['bbox']=[.2,.1,.3,.2]
    assert r.decide({},layout,{},c,None)=='HOLD_CANDIDATE_GEOMETRY'
    c['bbox']=[.1,.1,.2,.2];c['disposition']={'covered':True}
    assert r.decide({},layout,{},c,None)=='HOLD_REPRESENTED'


def test_prior_identity_fingerprint():
    assert fingerprint(['s','l',[.1,.1,.2,.2],[1]])!=fingerprint(['s','l',[.1,.1,.2,.2],[2]])


def test_exact_selection_never_returns_neighbor_and_fails_changed():
    def task(roi):
        i=dict(lot='L',ref='r',roi_id=roi,source_digest='s',layout_revision='l',page_sha='p',predecessor='x',page_no=1,bbox_normalized=[.1,.1,.2,.2],bbox=[10,10,20,20],word_indices=[1])
        return dict(identity=i,strategy='LOCAL_OCR',trace=dict(output_digest='o',request_sha256='q'))
    keep,other=task('one'),task('two')
    selected=dict(lot='L',ref='r',roi_id='one',identity=keep['identity'],strategy='LOCAL_OCR',output_digest='o',request_sha256='q')
    assert r.selected_tasks([keep,other],[selected])==[keep]
    with pytest.raises(ValueError):r.selected_tasks([other],[selected])
    with pytest.raises(ValueError):r.selected_tasks([keep], [dict(selected,output_digest='changed')])
    with pytest.raises(ValueError):r.selected_tasks([keep], [selected,selected])
