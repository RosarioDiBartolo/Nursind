import json
import sqlite3

import pytest
from fastapi.testclient import TestClient
from conftest import declare_lot
from api.inspector import Catalog
from api.server import create_app
from core.workspace.store import Workspace
from core.workspace.block_catalog import read_blocks
from core.workspace.block_catalog_migration import plan,apply


def fixture(tmp_path):
    runs=tmp_path/'runs';root=declare_lot(runs/'Block','City/2026')
    declare_lot(runs/'Block','Not processed')
    ws=Workspace(runs/'.workspace.sqlite');ws.initialize()
    key='Block/City/2026/artifacts'
    with ws.transaction(write=True) as db:
        db.execute('insert into lots values (?,?,?,?)',(key,'{}',str(root),'fixture'))
        db.execute('insert into documents values (?,?,?)',(key,'doc','{}'))
        db.execute('insert into pages values (?,?,?,?,?,?,?,?)',(key,'ref','doc',1,1,None,None,'{}'))
        db.execute('insert into sources values (?,?,?,?,?,?,?)',('source',key,'ref','ai','fixture','{"evidence":42}',1))
        db.execute("update metadata set value=235 where key='revision'")
    return runs,ws,key


def test_catalog_activation_preserves_snapshot_and_api(tmp_path,monkeypatch):
    runs,ws,key=fixture(tmp_path)
    before=read_blocks(ws.path)
    assert before['source']=='registered_only' and before['workspace_revision']==235
    assert len(before['blocks'][0]['lots'])==1
    with ws.transaction() as db:
        old_source=[tuple(r) for r in db.execute('select * from sources')]
    inventory=plan(runs)
    assert inventory['counts']==dict(declared=2,managed=1,problems=0)
    assert not any(t[0]=='catalog_state' for t in sqlite3.connect(ws.path).execute("select name from sqlite_master"))
    apply(runs,inventory);apply(runs,inventory)
    with ws.transaction() as db:
        assert [tuple(r) for r in db.execute('select * from sources')]==old_source
        assert db.execute('select ref from pages').fetchone()[0]=='ref'
        assert db.execute("select value from metadata where key='revision'").fetchone()[0]==235
    after=read_blocks(ws.path)
    assert after['source']=='explicit'
    assert after['blocks'][0]['lots'][0]['id']==before['blocks'][0]['lots'][0]['id']
    assert [l['managed'] for l in after['blocks'][0]['lots']]==[True,False]
    def fail(*args):raise AssertionError('Recursive discovery not allowed after activation')
    monkeypatch.setattr('api.inspector.discover_lots',fail)
    catalog=Catalog(runs)
    with TestClient(create_app(runs,tmp_path/'state',catalog=catalog),base_url='http://localhost') as client:
        response=client.get('/api/blocks')
        assert response.status_code==200 and response.json()==after
        assert client.get('/api/lots').json()==[key,'Block/Not processed/artifacts']


def test_stale_plan_and_missing_declaration_refused(tmp_path):
    runs,ws,key=fixture(tmp_path)
    inventory=plan(runs)
    with ws.transaction(write=True) as db:db.execute("update metadata set value=236 where key='revision'")
    with pytest.raises(ValueError,match='stale'):apply(runs,inventory)
    (runs/'Block/City/2026/manifest.json').unlink()
    inventory=plan(runs)
    assert any(p['reason']=='registered_not_declared' for p in inventory['problems'])
    with pytest.raises(ValueError,match='discrepancies'):apply(runs,inventory)
