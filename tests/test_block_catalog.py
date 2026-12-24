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
    monkeypatch.setattr('core.workspace.discovery.discover_lots',fail)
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

def test_explicit_block_manifest_cutover_without_legacy(tmp_path,monkeypatch):
    from core.config import load_lot_config
    from core.run_manifest import discover,select_lots,read_manifest
    from core.workspace.discovery import discover_lots
    runs,ws,key=fixture(tmp_path)
    block=runs/'Block'
    # Existing block config is unchanged through manifest consolidation.
    (block/'config.json').write_text(json.dumps({'steps':{'extract_documents':{'extract_workers':2}},'overrides':{'City/2026':{'extract_documents':{'extract_workers':4}}}}))
    current=load_lot_config(block/'City/2026')
    original=discover_lots(runs)
    migration=plan(runs)
    candidate=migration['manifests']['Block']
    assert len(candidate['lots'])==2 and all(l.get('id') for l in candidate['lots'])
    (block/'manifest.json').write_text(json.dumps(candidate))
    # Stale and missing child manifests cannot alter the explicit declaration.
    (block/'City/2026/manifest.json').write_text('not json')
    (block/'Not processed/manifest.json').unlink()
    def fail(*args):raise AssertionError('Recursive discovery inside explicit block')
    monkeypatch.setattr('core.run_manifest.children',fail)
    assert discover(block)=={key.removeprefix('Block/').removesuffix('/artifacts'):original[key],'Not processed':block/'Not processed/artifacts'}
    assert select_lots(block,'City/2026')=={'City/2026':original[key]}
    new=load_lot_config(block/'City/2026')
    assert (current.name,current.paths,current.steps,current.drive_root_id)==(new.name,new.paths,new.steps,new.drive_root_id)
    assert read_manifest(block/'stray','lot') is None
    # The full-root discovery can list immediate block dirs, but the explicit
    # block itself never traverses its children.


def test_explicit_manifest_rejects_duplicate_and_nested_lots(tmp_path):
    from core.run_manifest import discover
    block=tmp_path/'Block';block.mkdir()
    raw=dict(type='block',name='Block',id='b',lots=[
        dict(path='A',id='a',name='A',drive_root_id='x'),
        dict(path='A/B',id='b2',name='B',drive_root_id='y')])
    (block/'manifest.json').write_text(json.dumps(raw))
    with pytest.raises(ValueError,match='Overlapping'):discover(block)
    raw['lots'][1]['path']='B';raw['lots'][1]['id']='a'
    (block/'manifest.json').write_text(json.dumps(raw))
    with pytest.raises(ValueError,match='Invalid'):discover(block)

def test_publish_explicit_manifest_and_rollback_on_error(tmp_path,monkeypatch):
    from core.workspace.block_manifest_publication import publish_and_activate
    from core.workspace.block_catalog import read_blocks
    runs,ws,key=fixture(tmp_path)
    manifest=runs/'Block/manifest.json';old=manifest.read_bytes()
    inventory=plan(runs)
    def fail(*args):raise ValueError('forced activation failure')
    with monkeypatch.context() as m:
        m.setattr('core.workspace.block_manifest_publication.apply',fail)
        with pytest.raises(ValueError,match='forced'):
            publish_and_activate(runs,inventory,tmp_path/'backup1')
    assert manifest.read_bytes()==old and read_blocks(ws.path)['source']=='registered_only'
    publish_and_activate(runs,inventory,tmp_path/'backup2')
    assert json.loads(manifest.read_text())==inventory['manifests']['Block']
    assert read_blocks(ws.path)['source']=='explicit'
    assert (tmp_path/'backup2/0.manifest.json').read_bytes()==old

def test_catalog_ignores_unregistered_artifacts_and_refreshes_database(tmp_path):
    runs=tmp_path/'runs';root=declare_lot(runs/'Block','A')
    (root/'documents/docs').mkdir(parents=True)
    catalog=Catalog(runs)
    assert catalog.list_lots()==[]
    ws=Workspace(runs/'.workspace.sqlite');ws.initialize()
    with ws.transaction(write=True) as db:
        db.execute('insert into lots values (?,?,?,?)',('Block/A/artifacts','{}',str(root),'fixture'))
    catalog.last_scan-=31
    assert catalog.list_lots()==['Block/A/artifacts']

def test_catalog_additive_update_does_not_remove_existing(tmp_path):
    from core.workspace.block_manifest_publication import publish_and_activate
    runs,ws,key=fixture(tmp_path)
    publish_and_activate(runs,plan(runs),tmp_path/'backup')
    manifest=runs/'Block/manifest.json'
    raw=json.loads(manifest.read_text())
    raw['lots'].append(dict(path='New',id='new-lot',name='New',drive_root_id='fixture'))
    manifest.write_text(json.dumps(raw))
    update=plan(runs);apply(runs,update)
    assert len(read_blocks(ws.path)['blocks'][0]['lots'])==3
    raw['lots']=[l for l in raw['lots'] if l['id']!='new-lot'];manifest.write_text(json.dumps(raw))
    with pytest.raises(ValueError,match='removal or rekey'):apply(runs,plan(runs))

def test_trial_snapshot_uses_only_block_manifest(tmp_path):
    from core.integration.ai_review_trial import snapshot_config
    from core.workspace.block_manifest_publication import publish_and_activate
    from core.config import load_lot_config
    from core.run_manifest import discover
    runs,ws,key=fixture(tmp_path)
    source=runs/'Block/City/2026/artifacts'
    (runs/'Block/config.json').write_text(json.dumps({'steps':{'extract_documents':{'extract_workers':3}}}))
    publish_and_activate(runs,plan(runs),tmp_path/'backup')
    trial=tmp_path/'Trial';target=trial/'Other/2026/artifacts'
    snapshot_config(source,target,out_run=trial)
    snapshot_config(source,target,out_run=trial)
    assert (trial/'manifest.json').is_file()
    assert not (target.parent/'manifest.json').exists()
    assert discover(trial)=={'Other/2026':target}
    assert load_lot_config(target.parent).steps==load_lot_config(source.parent).steps
    assert load_lot_config(target.parent).drive_root_id==load_lot_config(source.parent).drive_root_id
    with pytest.raises(ValueError,match='isolato'):snapshot_config(source,runs/'Block/Test/artifacts',out_run=runs/'Block')
