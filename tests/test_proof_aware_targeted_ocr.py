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
              control_attestation_id='control',prior_index_sha='prior',reader=p.READER)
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
    with pytest.raises(ValueError,match='reader_model_changed'):
        p.execute(args,dict(plan,reader='PP-OCRv5-mobile-CPU'),r,proof,None)
    assert not reservation.exists()
    result=p.execute(args,plan,r,proof,None)
    assert calls==['source','reader','source-recheck'] and result['new_ocr_calls']==2
    assert result['canonical_changes']==0 and reservation.exists()
    assert len(result['receipts'])==1
    receipt=json.loads(Path(result['receipts'][0]['path']).read_text())
    assert receipt['consumer']['reader']=='PP-OCRv6-medium-CPU'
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


def residual(raw='06510', *, prior=(), **changes):
    word=dict(word_index=1,text=raw,confidence=99.28,line_id='r',x0=20,y0=20,x1=40,y1=30)
    layout=dict(words=[word] if raw else [],lines=[],width=100,height=100)
    page=dict(page_ref='d#p1',page_record={'quality_state':'READY'},
              integration_context=dict(page=dict(page_no=1),spatial_context=layout))
    identity=dict(source_digest='s',page_sha='p',layout_revision=fingerprint(layout),predecessor={})
    search=dict(search_id='a',kind='expected_punch_lane',expected_date='2023-02-02',
                row_id='r',line_id='r',lane_id='e',search_bbox=[.1,.15,.45,.35],
                confidence=dict(semantic='BOUND_ROW_DATE_SUPPORTED_LANE'),
                word_indices=[1] if raw else [],reason='unresolved',
                status='TOKENS_FOUND_NO_GEOMETRY_CANDIDATE' if raw else 'NO_TOKEN_FOUND_IN_FROZEN_OCR')
    search.update(changes)
    trace=dict(searches=[[search]],gaps=[],candidates=[],recovery_request=[])
    decisions=[]
    tasks,counts,_=p.tasks_from_trace(page,layout,identity,dict(exact_lot='lot',job_id='j'),
                                      trace,'digest',prior,decisions=decisions)
    return tasks,counts,decisions


@pytest.mark.parametrize('raw',['06510','1335o','06540'])
def test_unconsumed_high_confidence_and_prior(raw):
    tasks,_,decisions=residual(raw)
    task,=tasks
    assert task['strategy']=='LOCAL_OCR' and task['direction'] is None
    assert decisions[0]['decision']=='LOCAL_OCR'
    i=task['identity']
    prior=dict(layout=i['layout_revision'],words=[1],bbox=i['bbox'])
    assert residual(raw,prior=[prior])[1]['HOLD_PRIOR_OCR_OVERLAP']==1
    assert residual(raw,prior=[dict(prior,receipt='abc')])[2][0]['receipt_ids']==['abc']


def test_empty_requires_bound_cell_and_never_guesses_midnight_or_direction():
    assert residual('')[0][0]['strategy']=='CHECK_LOCAL_INK'
    assert residual('',lane_id=None)[0]==[]
    assert residual('',expected_date='2023-02-29')[0]==[]
    assert residual('',confidence={})[0]==[]
    assert residual('06540',search_bbox=[.1,.15,.39,.35])[1]['HOLD_CELL_BOUNDARY']==1
    assert residual(line_id='other')[0]==[]
    assert residual(event_ids=['represented'])[0]==[]
    for raw in ('00:00','U24:00','2400','0651'):
        assert residual(raw)[1]['PARSER_RECHECK_LITERAL']==1
    assert residual('E/U0700')[0]==[]


def test_grid_residual_uses_only_unconsumed_observed_slots():
    from core.workspace.analysis_grid_residuals import rejected_cells
    from test_weekday_only_grid import monthly_document
    layout=monthly_document()['layout']['pages'][0]
    for line in layout['lines']:
        for i in line['word_indices']:
            layout['words'][i]['line_id']=line['line_id']
    for day in (4,5,6,7):
        line=layout['lines'][day+1]
        idx=len(layout['words'])
        token='06510' if day==7 else '06:51'
        line['word_indices'].append(idx)
        line['text']+=' '+token
        layout['words'].append(dict(word_index=idx,line_id=line['line_id'],text=token,
            confidence=99,x0=94,x1=112,y0=line['y0'],y1=line['y1']))
    before=fingerprint(layout)
    cells,status=rejected_cells(layout)
    assert status=='DIAGNOSTIC_ONLY' and fingerprint(layout)==before
    assert [(s['expected_date'],s['word_indices']) for s in cells if s['reason']=='GRID_CLOCK_REJECTED']==[('2023-02-07',[idx])]
    assert rejected_cells(monthly_document(omitted=(2,))['layout']['pages'][0])==([], 'HOLD_CALENDAR')


def test_alias_and_inactive_review_block_f3():
    import sqlite3
    db=sqlite3.connect(':memory:')
    db.executescript("""
        CREATE TABLE documents(lot,id,payload);
        INSERT INTO documents VALUES('l','d','{"source_digest":"s"}');
        CREATE TABLE pages(lot,doc,ref,number);
        INSERT INTO pages VALUES('l','d','r',1);
        CREATE TABLE sources(lot,id,kind,ref,active,origin);
        CREATE TABLE detached_sources(lot,id,reason,payload);
        CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons);
        INSERT INTO canonical_review_history VALUES('l','r','SCOPED_INVENTORY_NONINTERSECTION_ONLY','s',1,'[]');
    """)
    record=dict(source_digest='s',page_no=1,lot='l',ref='r')
    p.check_history(db,record)
    db.execute("INSERT INTO sources VALUES('l','i','ai','r',0,NULL)")
    with pytest.raises(ValueError,match='history_protected'):
        p.check_history(db,record)
    db.execute("INSERT INTO pages VALUES('l','d','alias',1)")
    with pytest.raises(ValueError,match='physical_alias'):
        p.check_history(db,record)
    db.close()


@pytest.mark.parametrize('flags',[[],['--verbose'],['--json']])
def test_dry_cli_no_reader(tmp_path,monkeypatch,capsys,flags,caplog):
    import logging
    caplog.set_level(logging.INFO)
    out=tmp_path/'diagnostics'/'plan.json'
    args=['f3','--runs',str(tmp_path),'--revision','1','--out',str(out)]
    for key in ('scope','scope-sha','source-ledger','frame-report','control-receipt'):
        args.extend(['--'+key,'fixture'])
    monkeypatch.setattr(sys,'argv',args+flags)
    plan=dict(status='HOLD_NO_EXECUTION',tasks=[],new_ocr_calls=0,diagnostic_regions=['detail'])
    monkeypatch.setattr(p,'build',lambda a:(plan,None,None,None))
    monkeypatch.setattr(p,'CellReader',lambda:pytest.fail('reader invoked'))
    p.main()
    stdout=capsys.readouterr().out
    assert json.loads(out.read_bytes())==plan
    assert 'HOLD_NO_EXECUTION' in caplog.text
    if '--json' in flags:
        assert json.loads(stdout)==plan
    else:
        assert 'detail' not in stdout and 'ROI 0' in stdout


def test_stalled_preflight_reports_failure_without_output(tmp_path,monkeypatch,caplog):
    import logging
    import time
    from functools import partial
    caplog.set_level(logging.INFO)
    out=tmp_path/'diagnostics'/'failed.json'
    args=['f3','--runs',str(tmp_path),'--revision','1','--out',str(out)]
    for key in ('scope','scope-sha','source-ledger','frame-report','control-receipt'):
        args.extend(['--'+key,'fixture'])
    def blocked(args):
        time.sleep(.15)
        raise ValueError('stale_trace')
    monkeypatch.setattr(sys,'argv',args)
    monkeypatch.setattr(p,'build',blocked)
    monkeypatch.setattr(p,'progress_operation',partial(p.progress_operation,interval=.01))
    with pytest.raises(ValueError,match='stale_trace'):
        p.main()
    assert 'heartbeat' in caplog.text and 'failed' in caplog.text
    assert not out.exists()
