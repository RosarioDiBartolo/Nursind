from core.workspace.coverage_obligations import FRAME, obligation, queue_for, assess_positive, visual_items
from core.pipeline.fingerprints import fingerprint
import pytest


def ident(**changes):
    return dict(lot='L',ref='D#p1',source_digest='a'*64,layout_revision='b'*64,page_no=1,page_sha='c'*64,rotation_ccw=0,frame=FRAME,width=100,height=100,**changes)


def test_unknown_frame_never_produces_crop():
    i=ident();i.update(frame=None,rotation_ccw=None)
    o=obligation(i,'unreadable','a',[.1,.1,.2,.2],[1],action='LOCAL_OCR')
    assert o['status']=='INDETERMINATE' and o['bbox'] is None
    assert queue_for(i,[o],[])==[]


def test_deduplicates_and_defers_budget():
    i=ident(); items=[obligation(i,'ambiguous',str(n),[x,.1,x+.05,.2],[n],action='LOCAL_OCR') for n,x in enumerate((.1,.12,.3,.45,.6,.75))]
    tasks=queue_for(i,items,[])
    assert len(tasks)==4
    assert sum(x['proposal']=='DEFER_OVERLAP' for x in items)==1
    assert sum(x['proposal']=='DEFER_PAGE_BUDGET' for x in items)==1
    assert all(t['publication']=='PROPOSAL_ONLY' for t in tasks)


def test_prior_read_never_closes_gap():
    i=ident();o=obligation(i,'ambiguous','a',[.1,.1,.2,.2],[1],action='LOCAL_OCR')
    prior=dict(words='[1]',bbox='[10,10,20,20]',layout=i['layout_revision'],raw=None,receipt='abc')
    assert queue_for(i,[o],[prior])==[]
    assert o['status']=='OPEN' and o['proposal']=='PRIOR_EXACT_REGION'


def test_positive_evidence_exact_and_independent():
    i=ident();o=obligation(i,'ambiguous','a',[.1,.1,.2,.2],[1])
    proof=dict(decision='COVERED_EVENT',independent=True,bbox=o['bbox'],obligation_id=o['id'],identity_sha=fingerprint(i),raster_sha256='a'*64,artifact_sha256='b'*64,reviewer='independent_visual',visual_attestation='signed',event_id='e',occurrence=1,exact_date='2020-01-02',exact_time='12:30',direction='E',physical_anchor='anchor')
    assert assess_positive(o,i,proof)['status']=='COVERED_EVENT'
    with pytest.raises(ValueError):assess_positive(o,i,dict(proof,independent=False))
    with pytest.raises(ValueError):assess_positive(o,i,dict(proof,bbox=[.2,.2,.3,.3]))
    with pytest.raises(ValueError):assess_positive(o,i,dict(proof,decision='PHYSICALLY_BLANK'))
    assert assess_positive(o,i,dict(proof,decision='PHYSICALLY_BLANK',ink_absence_verified=True))['status']=='PHYSICALLY_BLANK'


def test_unbound_visual_evidence_preserved_without_crop():
    i=ident();r=dict(frame_bound=False,candidates=[dict(kind='no_token_ink',id='g',bbox=[.1,.1,.2,.2])])
    o,=visual_items(i,r)
    assert o['status']=='INDETERMINATE' and o['bbox'] is None


def test_geometry_binding_is_not_execution_admission():
    i=ident();o=obligation(i,'ambiguous','a',[.1,.1,.2,.2],[1],action='PROPOSE_GEOMETRY_BINDING')
    t,=queue_for(i,[o],[])
    assert t['execution_admissible'] is False
    assert t['priority']==2



def test_exact_batch_dispatch_and_persisted_report(tmp_path, monkeypatch):
    import json
    import sqlite3
    from core.workspace import coverage_obligations as cov

    runs=tmp_path/'runs'; diag=runs/'diagnostics'; diag.mkdir(parents=True)
    with sqlite3.connect(runs/'.workspace.sqlite') as db:
        db.execute('create table metadata(key text,value text)')
        db.execute("insert into metadata values('revision','3505')")
    journal=diag/'fixture.sqlite'
    i=ident();i.update(lot='Blocco 1/Meyer',ref='page')
    trace_id=dict(i,roi_id='r1',bbox_normalized=[.1,.1,.2,.2],bbox=[10,10,20,20],word_indices=[1],predecessor='prior')
    item=obligation(i,'ambiguous','e',[.1,.1,.2,.2],[1],action='LOCAL_OCR',trace=dict(identity=trace_id,job_id='job',output_digest='out',request_sha256='req'))
    entry,=queue_for(i,[item],[])
    with sqlite3.connect(journal) as db:
        db.execute('create table meta(key text,value text)')
        db.execute('create table queue(id text,lot text,ref text,payload blob)')
        db.executemany('insert into meta values(?,?)',[(k,json.dumps(v)) for k,v in dict(seal=dict(schema=cov.SCHEMA,producer=cov.policy_digest(),revision=3505),summary=dict(processed=1,expected_pages=1),batch_plan=dict(next_batch=[entry['id']])).items()])
        db.execute('insert into queue values(?,?,?,?)',(entry['id'],i['lot'],i['ref'],cov.pack(entry)))
    calls=[]
    def dry(*args,**kw):
        calls.append(kw);return dict(counts={'QUEUED_LOCAL_OCR':1})
    monkeypatch.setattr(cov.adapter,'run_bounded',dry)
    report=cov.run_batch(runs,journal)
    assert report['selected']==1 and report['publication']=='none'
    assert calls==[dict(max_new=1,max_pages=1,max_seconds=900,execute=False,selection=[dict(lot=i['lot'],ref=i['ref'],roi_id='r1',strategy='LOCAL_OCR',identity=trace_id,output_digest='out',request_sha256='req')])]
    from pathlib import Path
    assert json.loads(Path(report['report_path']).read_text(encoding='utf-8'))==report
    with sqlite3.connect(journal) as db:
        db.execute("update meta set value=? where key='summary'",(json.dumps(dict(processed=1,expected_pages=2)),))
    with pytest.raises(ValueError,match='batch_requires_complete'):
        cov.run_batch(runs,journal)
    assert len(calls)==1


def test_operation_heartbeat_and_cli_modes(monkeypatch, caplog, capsys):
    import importlib.util
    import json
    import logging
    import time
    from pathlib import Path
    from core.pipeline.progress import progress_operation
    from core.workspace import coverage_obligations as cov

    result=dict(processed=2,expected_pages=2,queued=1)
    monkeypatch.setattr(cov,'progress_operation',lambda stage:progress_operation(stage,interval=.01))
    def slow(*args):
        progress=args[-1]
        progress.phase('Indexing test receipts',total=2)
        time.sleep(.045)
        progress.advance(2)
        return result
    monkeypatch.setattr(cov,'_run',slow)
    caplog.set_level(logging.INFO)
    assert cov.run('runs','out',3505)==result
    assert any('heartbeat' in r.message and 'nessun elemento completato' in r.message for r in caplog.records)
    assert any('stato=success' in r.message for r in caplog.records)

    script=Path(__file__).resolve().parents[1]/'src/scripts/coverage_obligations.py'
    monkeypatch.syspath_prepend(str(script.parent))
    spec=importlib.util.spec_from_file_location('coverage_obligations_cli_test',script)
    cli=importlib.util.module_from_spec(spec);spec.loader.exec_module(cli)
    monkeypatch.setattr(cli,'run',lambda *args:result)
    argv=['--revision','3505','--out','out.sqlite']
    assert cli.main(argv)==0
    assert capsys.readouterr().out.startswith('Coverage census: 2/2')
    assert cli.main(argv+['--verbose','--json'])==0
    assert json.loads(capsys.readouterr().out)==result



def test_full_census_requires_all_completed_producer_scopes():
    import json
    import sqlite3
    from contextlib import ExitStack, closing
    from core.workspace.coverage_obligations import require_completed_producers
    with ExitStack() as stack:
        live,geo,v,replay=(stack.enter_context(closing(sqlite3.connect(':memory:'))) for _ in range(4))
        for db,table in ((live,'detail_projection'),(geo,'census'),(v,'pages')):
            db.execute(f'create table {table}(lot text)')
            db.execute(f'insert into {table} values(?)',('Blocco 1/Meyer',))
        v.execute('create table meta(key text,value text)')
        v.execute("insert into meta values('summary',?)",(json.dumps(dict(status='RUNNING',processed=1,expected=1)),))
        replay.execute('create table documents(lot text,pages int)')
        rep={'Blocco 1':(replay,dict(documents=1,pages=1))}
        with pytest.raises(ValueError,match='visual_producer_not_complete'):
            require_completed_producers(live,geo,{None:(v,{})},rep,'Blocco 1')
        v.execute("update meta set value=?",(json.dumps(dict(status='COMPLETE',processed=1,expected=1)),))
        with pytest.raises(ValueError,match='replay_producer_not_complete'):
            require_completed_producers(live,geo,{None:(v,{})},rep,'Blocco 1')
        replay.execute('insert into documents values(?,1)',('Blocco 1/Meyer',))
        require_completed_producers(live,geo,{None:(v,{})},rep,'Blocco 1')
