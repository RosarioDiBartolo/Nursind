import json
from hashlib import sha256
from pathlib import Path
import sys
import pytest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'/'scripts'))
import run_proof_aware_targeted_ocr as p
from core.pipeline.fingerprints import fingerprint


def test_control_seal_requires_upright_and_four_visible_matches(tmp_path,monkeypatch):
    sheet=tmp_path/'controls.png';sheet.write_bytes(b'geometry fixture')
    controls=[{'word_index':i,'layout_bbox':[i,0,i+1,1]} for i in range(4)]
    record=dict(source_digest='a'*64,page_no=2,lot='L',ref='D#p2',layout_revision='b'*64,
        page_sha='c'*64,status='HOLD_INDEPENDENT_CONTROL_ATTESTATION_PENDING',controls=controls,
        contact_sheet=str(sheet),contact_sha=sha256(sheet.read_bytes()).hexdigest(),
        proof={'rotation_ccw_resolved':0,'checksum':'proof'})
    report=dict(schema=p.FRAME_SCHEMA,new_ocr_calls=0,revision=3505,scope_ledger_sha='scope',records=[record])
    report['id']=fingerprint(report);path=tmp_path/'frame.json';path.write_text(json.dumps(report))
    monkeypatch.setattr(p.binding,'verify',lambda x:x)
    for verdicts,upright in [([True]*4,False),([True,True,True,False],True),([True]*3,True)]:
        with pytest.raises(ValueError,match='four_independent'):
            p.seal_controls(path,2,'a'*64,verdicts,'reviewer',upright=upright)
    receipt=p.seal_controls(path,2,'a'*64,[True]*4,'reviewer',upright=True)
    assert receipt['reader_text_upright'] and receipt['scope'].startswith('coordinate_binding_only')
    sheet.write_bytes(b'modified')
    with pytest.raises(ValueError,match='control_artifact_changed'):
        p.seal_controls(path,2,'a'*64,[True]*4,'reviewer',upright=True)


def test_no_execution_of_hold_plan():
    with pytest.raises(ValueError,match='plan_not_executable'):
        p.execute(None,{'status':'HOLD_NO_EXECUTION'},None,None,None)


def test_uncertain_reservation_is_prior_even_for_new_plan(tmp_path):
    root=tmp_path/'diagnostics/targeted-ocr-f3-reservations';root.mkdir(parents=True)
    item=dict(schema='nursind.targeted_ocr.inflight.v1',status='IN_FLIGHT_OR_UNCERTAIN_NO_AUTOMATIC_RETRY',
        regions=[dict(source_digest='a'*64,page_no=2,layout_revision='b'*64,word_indices=[3],bbox=[1,1,2,2])])
    item['id']=fingerprint(item);(root/'old-plan.json').write_text(json.dumps(item))
    prior,digest=p.reservation_inventory(tmp_path,'a'*64,2)
    assert prior==[dict(layout='b'*64,words=[3],bbox=[1,1,2,2])]
    assert p.prior_conflict({'identity':{'layout_revision':'b'*64,'word_indices':[3],'bbox':[1,1,2,2]}},prior)


def test_frame_controls_never_choose_time_tokens_or_incomplete_quadrants():
    from attest_targeted_ocr_frame import controls
    words=[]
    for i,(x,y) in enumerate([(10,10),(70,10),(10,70),(70,70)]):
        words.append(dict(word_index=i,text='LABEL',confidence=98,x0=x,y0=y,x1=x+10,y1=y+5))
    layout={'width':100,'height':100,'words':words}
    assert len(controls(layout,set()))==4
    words[0]['text']='07:15'
    assert controls(layout,set())==[]

def test_fake_runner_reserves_before_loading_and_writes_additive_receipts(tmp_path,monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace
    import pymupdf
    args=SimpleNamespace(runs=tmp_path,revision=3505,out=tmp_path/'diagnostics/output.json')
    r={'lot':'Blocco 1/L','ref':'D#p2'}
    i=dict(lot=r['lot'],ref=r['ref'],source_digest='a'*64,page_no=2,layout_revision='b'*64,
           word_indices=[3],bbox=[1,1,2,2],roi_id='r')
    t=dict(identity=i,trace={},strategy='LOCAL_OCR',expected_gaps=[],direction=None,printed_date=None)
    plan=dict(status='GUARDED_LOCAL_PROPOSAL_PLAN',tasks=[t],source='a'*64,page_no=2,id='plan',
              control_attestation_id='control',prior_index_sha='prior')
    proof={'rotation_ccw_resolved':0}
    calls=[]
    reservation=tmp_path/'diagnostics/targeted-ocr-f3-reservations/plan.json'
    def read(*_):
        assert reservation.exists()
        calls.append('source')
        return b'fake pdf'
    monkeypatch.setattr(p,'read_verified_source',read)
    monkeypatch.setattr(p,'reverify_source_before_commit',lambda *_:calls.append('source-recheck'))
    @contextmanager
    def snapshot(*_):yield None
    monkeypatch.setattr(p.analysis,'snapshot',snapshot)
    monkeypatch.setattr(p,'current_trace',lambda *_:(None,{'rotation_ccw':None},None,None,None,None))
    monkeypatch.setattr(p,'geometry_guard',lambda *_:None)
    monkeypatch.setattr(p,'source_box',lambda *_:([1,1,2,2],0))
    class Doc:
        def __enter__(self):return self
        def __exit__(self,*_):pass
        def __getitem__(self,k):return object()
    monkeypatch.setattr(pymupdf,'open',lambda **_:Doc())
    class Reader:
        def __call__(self,*_):
            calls.append('reader')
            return [{'variant':'raw','text':'07:15','score':.9},{'variant':'contrast','text':'07:15','score':.9}]
    monkeypatch.setattr(p,'CellReader',Reader)
    monkeypatch.setattr(p.adapter,'literal_proposal',lambda *_:{'suggested_event':None,'approval_required':True})
    monkeypatch.setattr(p.adapter,'output_root',lambda *_:tmp_path/'diagnostics/proposals')
    result=p.execute(args,plan,r,proof,None)
    assert calls==['source','reader','source-recheck'] and result['new_ocr_calls']==2
    assert result['canonical_changes']==0 and reservation.exists()
    assert len(result['receipts'])==1
    with pytest.raises(ValueError,match='prior_receipt_exists'):
        p.execute(args,plan,r,proof,None)

def test_clock_context_prioritizes_dated_explicit_lane_not_metadata_or_durations():
    words=[]
    def add(line,text,x,idx):
        words.append(dict(line_id=line,text=text,word_index=idx,x0=x,x1=x+9,
                          y0=idx//4*12,y1=idx//4*12+5,confidence=90))
    for day in range(1,7):
        line=f'L{day}'
        add(line,f'{day:02d}',38,day*4)
        add(line,'60650' if day==6 else 'E0650',55,day*4+1)
        add(line,'U14:00',92,day*4+2)
        add(line,'07:12',600,day*4+3)
    layout={'words':words,'lines':[{'text':'Rilevazione del mese di Febbraio 2016'}]}
    page={'page_record':{'page_year':'2016','page_month':'2'}}
    context=p.clock_context_index(page,layout)
    assert context[25]['expected_direction']=='E' and not context[25]['explicit_target_marker']
    assert context[26]['expected_direction']=='U' and context[26]['explicit_target_marker']
    assert context[26]['printed_day_cell']=='06'
    assert 24 not in context and 27 not in context
    assert 'selection context only' in context[25]['inference_limit']
    assert p.clock_context_index({'page_record':{'page_year':'2016','page_month':'3'}},layout)=={}
