"""Opt-in sequence reuses existing checkpoints; no implicit Compose or source refresh."""
from contextlib import nullcontext
from copy import deepcopy
import pytest
from core.semantic import analysis_sequence as s
from core.pipeline.checkpoint_modes import ExecutionMode


def complete_report(steps=s.UPSTREAM):
    return {'outcomes':[dict(step=x,action='run',status='ok') for x in steps]}


def test_exact_legacy_sequence_offline_extract_no_duplicate(monkeypatch):
    import core.semantic.pipeline as p
    calls=[]
    def run(config,steps,verbose,**kw):calls.append((steps,kw));return complete_report(steps)
    monkeypatch.setattr(p,'run',run)
    report=s.run_upstream(object(),False)
    assert s.completed_upstream(report)
    assert [x[0]for x in calls]==[['scan','collect_pdfs'],['extract_documents'],['parse_documents']]
    assert [x[1]['offline']for x in calls]==[False,True,False]
    assert all(x[1]['mode']==ExecutionMode.RESUME and not x[1]['ocr_recovery']for x in calls)
    calls.clear()
    def partial(config,steps,verbose,**kw):
        calls.append(steps);r=complete_report(steps)
        if 'extract_documents'in steps:r['outcomes'][0]['status']='warning'
        return r
    monkeypatch.setattr(p,'run',partial)
    assert not s.completed_upstream(s.run_upstream(object(),False))
    assert calls==[['scan','collect_pdfs'],['extract_documents']]


def fixture(monkeypatch,tmp_path,*,old_job=None,hold=False):
    block='Blocco 1';root=tmp_path;calls=[]
    plan=dict(schema=s.SCHEMA,block=block,runs_root=root,workspace=root/'ws.sqlite',snapshot_revision=1,steps=list(s.PUBLIC),internal_checkpoint_steps=list(s.UPSTREAM),pages=10,composition='NOT_SCHEDULED',publication='none',lots=[dict(lot=block+'/A/artifacts',action='REUSE_SEALED',status='OK',receipt={'pages':10}),dict(lot=block+'/B/artifacts',action='HOLD'if hold else 'RESUME_UPSTREAM',status='HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS'if hold else 'NEEDS_CHECKPOINT_RESUME')])
    monkeypatch.setattr(s,'plan_sequence',lambda run:deepcopy(plan))
    monkeypatch.setattr(s,'job_status',lambda *a:old_job)
    monkeypatch.setattr(s,'run_lease',lambda p:nullcontext())
    monkeypatch.setattr(s,'prepare_config',lambda p:calls.append(('config',p)) or p)
    monkeypatch.setattr(s,'guarded_input',lambda *a:None)
    monkeypatch.setattr(s,'lot_receipt',lambda *a:dict(pages=5))
    monkeypatch.setattr(s,'run_upstream',lambda config,v,**kw:calls.append(('upstream',config)) or complete_report())
    class Read:
        def execute(self,*a):pass
        def close(self):pass
    monkeypatch.setattr(s,'read_db',lambda *a:Read())
    monkeypatch.setattr(s,'execute_block',lambda r,**kw:calls.append(('analyze',kw)) or dict(status='COMPLETE_WITH_HOLD',pages=15,analysis=dict(done=15)))
    return calls


def test_sequence_dry_run_and_reuse_complete_lot(monkeypatch,tmp_path):
    calls=fixture(monkeypatch,tmp_path)
    preview=s.sequence(tmp_path,dry_run=True)
    assert preview['status']=='DRY_RUN' and not calls
    result=s.sequence(tmp_path,resume=True)
    assert [x[0]for x in calls]==['config','upstream','analyze'] and calls[0][1].name=='artifacts' and calls[0][1].parent.name=='B'
    assert calls[2][1]['resume'] is False # upstream resume may precede the first Analyze job
    assert result['status']=='COMPLETE_WITH_HOLD' and result['pages']==15 and result['composition']=='NOT_SCHEDULED'


def test_protected_and_existing_job_guards(monkeypatch,tmp_path):
    calls=fixture(monkeypatch,tmp_path,hold=True)
    assert s.sequence(tmp_path)['status']=='HOLD_UPSTREAM' and not calls
    calls=fixture(monkeypatch,tmp_path,old_job=dict(job_id='sealed'))
    assert s.sequence(tmp_path)['status']=='HOLD_NEW_ANALYSIS_JOB_REQUIRED' and not calls
    s.sequence(tmp_path,new_job=True,resume=True)
    assert [x[0]for x in calls]==['config','upstream','analyze'] and calls[-1][1]['new_job'] and not calls[-1][1]['resume']


def test_interruption_missing_checkpoint_and_bad_budget_no_analyze(monkeypatch,tmp_path):
    calls=fixture(monkeypatch,tmp_path)
    def interrupted(*a,**kw):
        calls.append(('interrupted',None));return {'outcomes':[dict(step='scan',status='interrupted')]}
    monkeypatch.setattr(s,'run_upstream',interrupted)
    assert s.sequence(tmp_path)['status']=='PAUSED_UPSTREAM' and [x[0]for x in calls]==['config','interrupted']
    calls.clear()
    monkeypatch.setattr(s,'run_upstream',lambda *a,**kw:dict(outcomes=[dict(step='scan',status='ok',action='run')]))
    assert s.sequence(tmp_path)['status']=='HOLD_UPSTREAM' and [x[0]for x in calls]==['config']
    calls.clear()
    with pytest.raises(ValueError,match='Budget'):s.sequence(tmp_path,max_regions=101)
    assert not calls


def test_selection_alias_and_no_arbitrary_block(tmp_path):
    assert s.want_sequence([],None,'analyze_documents') and s.want_sequence(['scan_documents','collect_pdfs','analyze_documents'],None,None)
    assert not s.want_sequence(['extract_documents','parse_documents','analyze_documents'],None,None)
    with pytest.raises(ValueError):s.want_sequence([], 'parse_documents','analyze_documents')
    path=tmp_path/'Blocco 3';path.mkdir()
    with pytest.raises(ValueError,match='migrazione del registro'):s.registry(path)


def test_fresh_checkpoint_guard_preserves_existing_sources_and_generation(tmp_path):
    import sqlite3,json
    db=sqlite3.connect(':memory:');lot='Blocco 1/Test/artifacts';db.executescript('CREATE TABLE sources(lot);CREATE TABLE detached_sources(lot);CREATE TABLE lots(id,manifest);')
    assert s.guarded_input(db,tmp_path,lot) is None
    db.execute('INSERT INTO lots VALUES(?,?)',(lot,json.dumps({'generation':'old'})))
    assert s.guarded_input(db,tmp_path,lot)=='HOLD_EXISTING_PARSED_REQUIRES_EXPLICIT_REPAIR'
    db.execute('INSERT INTO sources VALUES(?)',(lot,))
    assert s.guarded_input(db,tmp_path,lot)=='HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS'
    db.execute('DELETE FROM sources');db.execute('DELETE FROM lots')
    pointer=tmp_path/lot/'parsed/run_manifest.json';pointer.parent.mkdir(parents=True);pointer.write_text(json.dumps({'scoped_parser':True}),encoding='utf8')
    assert s.guarded_input(db,tmp_path,lot)=='HOLD_PROTECTED_SCOPED_PARSER'


def test_guard_rechecked_before_parse(monkeypatch):
    import core.semantic.pipeline as p
    calls=[];checks=iter([None,None,'HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS'])
    monkeypatch.setattr(p,'run',lambda config,steps,verbose,**kw:calls.append(steps) or complete_report(steps))
    r=s.run_upstream(object(),False,guard=lambda:next(checks))
    assert calls==[['scan','collect_pdfs'],['extract_documents']]
    assert r['outcomes'][-1]['reason']=='HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS' and not s.completed_upstream(r)


def test_catalog_registered_fresh_lot_plans_only_missing_checkpoint(tmp_path):
    import sqlite3,json
    run=tmp_path/'runs'/'Blocco 1';run.mkdir(parents=True)
    (run/'manifest.json').write_text(json.dumps({'type':'block','id':'block-id','name':'Blocco 1','lots':[{'id':'lot-id','path':'Fresh','name':'Fresh','drive_root_id':'approved-source'}]}),encoding='utf8')
    workspace=run.parent/'.workspace.sqlite';db=sqlite3.connect(workspace)
    db.executescript('''CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('schema',1),('revision',5);
      CREATE TABLE catalog_state(key,value);INSERT INTO catalog_state VALUES('inventory','sealed');
      CREATE TABLE catalog_blocks(id,scope,name);INSERT INTO catalog_blocks VALUES('block-id','Blocco 1','Blocco 1');
      CREATE TABLE catalog_lots(id,block_id,scope,name,workspace_lot);INSERT INTO catalog_lots VALUES('lot-id','block-id','Blocco 1/Fresh','Fresh','Blocco 1/Fresh/artifacts');
      CREATE TABLE lots(id,manifest);CREATE TABLE sources(lot);CREATE TABLE detached_sources(lot);''');db.commit();db.close()
    plan=s.plan_sequence(run)
    assert plan['lots'][0]['action']=='RESUME_UPSTREAM' and plan['lots'][0]['status']=='NEEDS_CHECKPOINT_RESUME'
    assert not (run/'Fresh/artifacts').exists()
    with sqlite3.connect(workspace) as db:db.execute("UPDATE catalog_lots SET id='wrong'")
    with pytest.raises(ValueError,match='Identita del lotto'):s.plan_sequence(run)
    assert not (run/'Fresh/artifacts').exists()
