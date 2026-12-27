import json
from pathlib import Path
import pytest
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import seal
from core.workspace.geometry_recovery_high import build as pilot_build,execute as pilot_execute,SCHEMA as PILOT_SCHEMA,policy as high_policy
from core.workspace.geometry_recovery_high_full import build,execute,pilot_receipts,physical
from test_geometry_recovery_high import fixture


def seal_files(pilot):
    return file_digest(pilot/'plan.json'),file_digest(pilot/'report.json')


def readings(*_):
    return [dict(variant='raw',text='E19:55',score=.99),dict(variant='contrast',text='E19:55',score=.99)]


def test_prior_preserved_exact_no_new_read(tmp_path):
    ws,cache,census,triage=fixture(tmp_path)
    sha=file_digest(triage);p=high_policy()
    pilot=tmp_path/'pilot';pilot.mkdir()
    original=pilot_build(ws,cache,census,triage,sha,7,limit=1)
    (pilot/'plan.json').write_text(json.dumps(original),encoding='utf-8')
    report=pilot_execute(ws,cache,census,triage,sha,original,pilot,reader=readings)
    assert report['counts']['new_reads']==1
    ps,rs=seal_files(pilot)
    before=file_digest(ws)
    plan=build(ws,cache,census,triage,sha,pilot,ps,rs,7)
    assert plan['counts']==dict(prior_reused=1,new_queued=0)
    def never(*args):raise AssertionError('prior was reread')
    result=execute(ws,cache,census,triage,sha,pilot,ps,rs,plan,tmp_path/'full',reader=never)
    assert result['counts']=={'prior_reused':1} and not result['regions']
    assert file_digest(ws)==before and p==high_policy()
    # Corrupted pilot checkpoint never falls back to fresh OCR.
    receipt=pilot/Path(report['regions'][0]['path'])
    receipt.write_text('{}',encoding='utf-8')
    with pytest.raises(ValueError):pilot_receipts(pilot,ps,rs,sha,7)


def test_new_checkpoint_resume_and_scope(tmp_path):
    ws,cache,census,triage=fixture(tmp_path)
    sha=file_digest(triage);pilot=tmp_path/'pilot';pilot.mkdir()
    # A legitimate empty high pilot fixture: no prior candidate read.
    original=seal(dict(schema=PILOT_SCHEMA,workspace_revision=7,triage_sha256=sha,policy=high_policy(),tasks=[]))
    report=seal(dict(schema=PILOT_SCHEMA,workspace_revision=7,plan_sha256=original['checksum'],regions=[],publication='none'))
    (pilot/'plan.json').write_text(json.dumps(original),encoding='utf-8')
    (pilot/'report.json').write_text(json.dumps(report),encoding='utf-8')
    ps,rs=seal_files(pilot)
    plan=build(ws,cache,census,triage,sha,pilot,ps,rs,7,max_fresh=1)
    assert plan['counts']==dict(prior_reused=0,new_queued=1)
    calls=[]
    def reader(*args):
        calls.append(1)
        return readings()
    out=tmp_path/'full';before=file_digest(ws)
    result=execute(ws,cache,census,triage,sha,pilot,ps,rs,plan,out,reader=reader)
    assert result['counts']['new_reads']==1 and calls==[1]
    result=execute(ws,cache,census,triage,sha,pilot,ps,rs,plan,out,reader=reader)
    assert result['counts']['reused_checkpoint']==1 and calls==[1]
    assert file_digest(ws)==before
    saved=json.loads((out/result['regions'][0]['path']).read_bytes())
    assert saved['schema']==PILOT_SCHEMA and saved['proposal']['approval_required']
    changed=dict(plan,tasks=[])
    changed=seal({k:v for k,v in changed.items() if k!='checksum'})
    with pytest.raises(ValueError,match='full_high_scope_changed'):
        execute(ws,cache,census,triage,sha,pilot,ps,rs,changed,out,reader=reader)


def test_physical_rotation_inverse():
    task=dict(identity=dict(source_digest='a',page_no=1,rotation_ccw=90),triage_row=dict(bbox_normalized=[.1,.2,.3,.4]))
    key,box=physical(task)
    assert key==('a',1) and box==(.6,.1,.8,.3)


def test_rebind_only_unchanged_lots(tmp_path):
    import sqlite3
    ws,cache,census,triage=fixture(tmp_path)
    sha=file_digest(triage);pilot=tmp_path/'pilot';pilot.mkdir()
    original=pilot_build(ws,cache,census,triage,sha,7,limit=1)
    (pilot/'plan.json').write_text(json.dumps(original),encoding='utf-8')
    pilot_execute(ws,cache,census,triage,sha,original,pilot,reader=readings)
    ps,rs=seal_files(pilot)
    with sqlite3.connect(ws) as conn:
        conn.executescript("CREATE TABLE changes(revision,action,lot,source_id,detail,at); INSERT INTO changes VALUES(8,'manual_evidence','other','id','{}','now'); UPDATE metadata SET value='8' WHERE key='revision';")
    with sqlite3.connect(cache) as conn:conn.execute("UPDATE metadata SET value='8' WHERE key='revision'")
    reb=build(ws,cache,census,triage,sha,pilot,ps,rs,8,historical_revision=7)
    assert reb['rebind']['changed_lots']==['other'] and reb['counts']['prior_reused']==1
    assert reb['workspace_revision']==8 and reb['historical_revision']==7
    def never(*args):raise AssertionError('reread')
    assert execute(ws,cache,census,triage,sha,pilot,ps,rs,reb,tmp_path/'full',reader=never)['counts']['prior_reused']==1
    with sqlite3.connect(ws) as conn:conn.execute("UPDATE changes SET lot='lot' WHERE revision=8")
    held=build(ws,cache,census,triage,sha,pilot,ps,rs,8,historical_revision=7)
    assert held['counts']['HOLD_CHANGED_LOT']==1 and held['counts']['prior_reused']==0
    with sqlite3.connect(ws) as conn:conn.execute("UPDATE changes SET action='unknown' WHERE revision=8")
    with pytest.raises(ValueError,match='historical_rebind_unknown_change'):
        build(ws,cache,census,triage,sha,pilot,ps,rs,8,historical_revision=7)


def test_rebind_output_preserves_plan_and_checkpoints(tmp_path):
    import sqlite3
    from core.workspace.geometry_recovery_high_full import install_plan
    ws,cache,census,triage=fixture(tmp_path)
    sha=file_digest(triage);pilot=tmp_path/'pilot';pilot.mkdir()
    original=seal(dict(schema=PILOT_SCHEMA,workspace_revision=7,triage_sha256=sha,policy=high_policy(),tasks=[]))
    report=seal(dict(schema=PILOT_SCHEMA,workspace_revision=7,plan_sha256=original['checksum'],regions=[],publication='none'))
    (pilot/'plan.json').write_text(json.dumps(original),encoding='utf-8')
    (pilot/'report.json').write_text(json.dumps(report),encoding='utf-8')
    ps,rs=seal_files(pilot);out=tmp_path/'full'
    old=build(ws,cache,census,triage,sha,pilot,ps,rs,7,max_fresh=1)
    install_plan(out/'plan.json',old)
    first=execute(ws,cache,census,triage,sha,pilot,ps,rs,old,out,reader=readings)
    receipt=out/first['regions'][0]['path'];before=file_digest(receipt)
    with sqlite3.connect(ws) as conn:
        conn.executescript("CREATE TABLE changes(revision,action,lot,source_id,detail,at); INSERT INTO changes VALUES(8,'manual_evidence','other','id','{}','now'); UPDATE metadata SET value='8' WHERE key='revision';")
    with sqlite3.connect(cache) as conn:conn.execute("UPDATE metadata SET value='8' WHERE key='revision'")
    reb=build(ws,cache,census,triage,sha,pilot,ps,rs,8,max_fresh=1,historical_revision=7)
    install_plan(out/'plan.json',reb,allow_rebind=True)
    assert list((out/'plan-history').glob('*.json'))
    def never(*args):raise AssertionError('reread unchanged task')
    result=execute(ws,cache,census,triage,sha,pilot,ps,rs,reb,out,reader=never)
    assert result['counts']['reused_checkpoint']==1 and file_digest(receipt)==before
