import json
import sqlite3
import pytest
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import seal,policy as default_policy
from core.workspace.geometry_recovery_high import TRIAGE_SCHEMA,DECISION
from core.workspace.geometry_recovery_subset import build,execute,install_plan,PREFILTER_SCHEMA
from test_geometry_recovery_runner import case


def fixture(tmp_path,historical=False,overlap=False):
    ws,cache,census,page,gaps,record,history,readings=case(tmp_path,historical=historical)
    prefilter=tmp_path/'prefilter.json'
    prefilter.write_text(json.dumps(seal(dict(schema=PREFILTER_SCHEMA,historical_revision=7,current_revision=7,pages=[['lot',page['page_ref'],1]]))),encoding='utf-8')
    triage=tmp_path/'triage.json'
    row=dict(lot='other',ref='other#p1',roi_id='high',decision=DECISION,source_digest=page['integration_context']['page']['source_digest'] if overlap else 'other',rotation_ccw=0,bbox_normalized=[.5,.2,.6,.23])
    triage.write_text(json.dumps(seal(dict(schema=TRIAGE_SCHEMA,revision=7,provisional_candidates_not_verified=True,records=[row]))),encoding='utf-8')
    return ws,cache,census,prefilter,triage,history,readings


@pytest.mark.parametrize('historical',[True,False])
def test_subset_reuse_or_local_crop(tmp_path,historical):
    ws,cache,census,prefilter,triage,history,readings=fixture(tmp_path,historical=historical)
    ps,ts=file_digest(prefilter),file_digest(triage);p=default_policy()
    plan=build(ws,cache,census,prefilter,ps,triage,ts,7,7)
    assert len(plan['entries'])==1 and plan['entries'][0]['task']['state']==('reuse_historical' if historical else 'queued')
    calls=[]
    def reader(*_):calls.append(1);return readings
    out=tmp_path/'out'
    before=file_digest(ws)
    report=execute(ws,cache,census,prefilter,ps,triage,ts,plan,out,history_paths=[history],reader=reader)
    assert report['counts']['reused_historical' if historical else 'new_reads']==1
    assert len(calls)==(0 if historical else 1)
    assert execute(ws,cache,census,prefilter,ps,triage,ts,plan,out,history_paths=[history],reader=reader)['counts']['reused_checkpoint']==1
    assert len(calls)==(0 if historical else 1) and file_digest(ws)==before and default_policy()==p
    result=json.loads((out/report['regions'][0]['path']).read_bytes())
    assert result['proposal']['approval_required']


def test_exclude_high_overlap(tmp_path):
    ws,cache,census,prefilter,triage,*_=fixture(tmp_path,overlap=True)
    plan=build(ws,cache,census,prefilter,file_digest(prefilter),triage,file_digest(triage),7,7)
    assert not plan['entries'] and plan['counts']['HOLD_OVERLAP_HIGH_OR_PRIOR_REGION']==1


def test_rebind_and_resume(tmp_path):
    ws,cache,census,prefilter,triage,history,readings=fixture(tmp_path)
    ps,ts=file_digest(prefilter),file_digest(triage)
    plan=build(ws,cache,census,prefilter,ps,triage,ts,7,7);out=tmp_path/'out'
    install_plan(out/'plan.json',plan)
    report=execute(ws,cache,census,prefilter,ps,triage,ts,plan,out,reader=lambda *_:readings)
    receipt=out/report['regions'][0]['path'];before=file_digest(receipt)
    with sqlite3.connect(ws) as conn:
        conn.executescript("CREATE TABLE changes(revision,action,lot,source_id,detail,at); INSERT INTO changes VALUES(8,'manual_evidence','other','id','{}','now'); UPDATE metadata SET value='8' WHERE key='revision';")
    with sqlite3.connect(cache) as conn:conn.execute("UPDATE metadata SET value='8' WHERE key='revision'")
    reb=build(ws,cache,census,prefilter,ps,triage,ts,8,7)
    install_plan(out/'plan.json',reb,allow_rebind=True)
    def never(*args):raise AssertionError('reread unchanged task')
    assert execute(ws,cache,census,prefilter,ps,triage,ts,reb,out,reader=never)['counts']['reused_checkpoint']==1
    assert file_digest(receipt)==before
    with sqlite3.connect(ws) as conn:conn.execute("UPDATE changes SET lot='lot' WHERE revision=8")
    held=build(ws,cache,census,prefilter,ps,triage,ts,8,7)
    assert not held['entries'] and held['counts']['HOLD_CHANGED_LOT']==1
