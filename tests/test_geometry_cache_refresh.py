import json
from contextlib import closing
import sqlite3
import time
import zlib

import pytest
from fastapi.testclient import TestClient
from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace import expected_punch_gaps as gaps
from core.workspace import geometry_cache_refresh as refresh
from test_operational_geometry_gaps import sample


def blob(page):
    return zlib.compress(json.dumps(dict(page=page)).encode())


def fixture(tmp_path,monkeypatch):
    workspace=tmp_path/'.workspace.sqlite';p,r=sample();q=dict(p,page_ref='q');v=dict(p,page_ref='v')
    with sqlite3.connect(workspace) as db:
        db.executescript('CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES("revision","7"); CREATE TABLE detail_projection(lot,ref,payload,PRIMARY KEY(lot,ref)); CREATE TABLE changes(revision INTEGER PRIMARY KEY,action,lot);')
        db.executemany('INSERT INTO detail_projection VALUES(?,?,?)',[('A','p',blob(p)),('A','q',blob(q)),('B','v',blob(v))])
    calls=[]
    def assessor(page,*_):
        calls.append(page['page_ref']);return dict(r,effective_page_sha256=fingerprint(page))
    monkeypatch.setattr(gaps,'assess_page',assessor)
    old=gaps.cache_path(workspace)
    gaps.generate(workspace,old,7,[dict(r,lot=lot,ref=page['page_ref'],effective_page_sha256=fingerprint(page)) for lot,page in [('A',p),('A',q),('B',v)]])
    conf=dict(schema=refresh.SCHEMA,enabled=True,initial_cache_sha=file_digest(old),visual_ledger=None,visual_sha=None)
    (tmp_path/refresh.CONFIG).write_text(json.dumps(conf))
    return workspace,old,p,q,v,calls,conf


def change(workspace,p,*,revision=8,action='event_revision',lot='A'):
    with sqlite3.connect(workspace) as db:
        db.execute('UPDATE metadata SET value=? WHERE key="revision"',(str(revision),));db.execute('INSERT INTO changes VALUES(?,?,?)',(revision,action,lot))
        db.execute('UPDATE detail_projection SET payload=? WHERE lot=? AND ref=?',(blob(dict(p,changed=revision)),lot,p['page_ref']))


def test_scoped_refresh_avoids_unrelated_payloads_and_preserves_old(tmp_path,monkeypatch):
    workspace,old,p,q,v,calls,conf=fixture(tmp_path,monkeypatch);old_sha=file_digest(old);old_bytes=old.read_bytes()
    change(workspace,p);before=file_digest(workspace);calls.clear();result=refresh.refresh_once(workspace,8)
    assert result['status']=='installed' and result['mode']=='scoped_lots'
    assert result['payloads_read']==2 and result['changed']==1 and result['reused']==2 and calls==['p']
    assert file_digest(workspace)==before and file_digest(old)!=old_sha
    archive=next((tmp_path/'.geometry-gaps-history').glob('rev7-*.sqlite'));assert archive.read_bytes()==old_bytes
    with closing(sqlite3.connect(archive)) as a,closing(sqlite3.connect(old)) as b:
        assert a.execute('SELECT * FROM candidate_pages WHERE lot="B"').fetchall()==b.execute('SELECT * FROM candidate_pages WHERE lot="B"').fetchall()
    assert refresh._metadata(old)['revision']=='8'
    change(workspace,p,revision=9);result=refresh.refresh_once(workspace,9)
    assert result['status']=='installed' and len(list((tmp_path/'.geometry-gaps-history').glob('*.sqlite')))==2


def test_same_revision_reclassification_is_scoped_and_repeatable(tmp_path, monkeypatch):
    from core.workspace import geometry_publication
    workspace, old, *_ = fixture(tmp_path, monkeypatch)
    original = file_digest(old)
    before = file_digest(workspace)
    def remove_one(src, dst, lot, ref):
        assert (lot, ref) == ('A', 'p')
        return dst.execute('DELETE FROM candidate_pages WHERE lot=? AND ref=?', (lot, ref)).rowcount
    monkeypatch.setattr(geometry_publication, '_filter', remove_one)
    scope = [('A', 'p')]
    result = refresh.refresh_once(workspace, 7, scope=scope)
    assert result['filtered'] == 1 and result['gaps'] == 2
    assert file_digest(workspace) == before
    archive = next((tmp_path/'.geometry-gaps-history').glob('rev7-*.sqlite'))
    assert file_digest(archive) == original
    with closing(sqlite3.connect(old)) as db:
        assert set(db.execute('SELECT lot,ref FROM candidate_pages')) == {('A','q'),('B','v')}
    current = file_digest(old)
    assert refresh.refresh_once(workspace, 7, scope=scope)['status'] == 'current'
    assert file_digest(old) == current


@pytest.mark.parametrize("flags", [[], ["--verbose"], ["--json"]])
def test_worker_output_contract(tmp_path, monkeypatch, capsys, flags):
    workspace, *_ = fixture(tmp_path, monkeypatch)
    monkeypatch.setattr('sys.argv', ['worker', '--workspace', str(workspace), '--revision', '7', *flags])
    refresh.main()
    output = capsys.readouterr().out
    if '--json' in flags:
        assert json.loads(output)['status'] == 'current'
    else:
        assert output.startswith('Geometry current') and str(gaps.cache_path(workspace)) in output


def test_unknown_journal_falls_back_to_full_read_only(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);change(workspace,p,action='future_global_mutation')
    result=refresh.refresh_once(workspace,8)
    assert result['mode']=='full_fallback' and result['payloads_read']==3


def test_missing_revision_or_unexplained_inventory_falls_back(tmp_path,monkeypatch):
    workspace,old,p,q,v,*_=fixture(tmp_path,monkeypatch);change(workspace,p,revision=9)
    result=refresh.refresh_once(workspace,9);assert result['mode']=='full_fallback'
    change(workspace,p,revision=10)
    with sqlite3.connect(workspace) as db:db.execute('DELETE FROM detail_projection WHERE lot="B"')
    result=refresh.refresh_once(workspace,10);assert result['mode']=='full_fallback' and result['removed']==1


def test_revision_race_never_replaces_cache(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);change(workspace,p);previous=file_digest(old)
    wrapped=refresh._refresh_scoped
    def race(*args):
        result=wrapped(*args);change(workspace,p,revision=9);return result
    monkeypatch.setattr(refresh,'_refresh_scoped',race)
    with pytest.raises(refresh.RefreshError,match='workspace_revision_changed'):refresh.refresh_once(workspace,8)
    assert file_digest(old)==previous and refresh._metadata(old)['revision']=='7'


def test_untrusted_sha_fails_without_writes(tmp_path,monkeypatch):
    workspace,old,p,q,v,calls,conf=fixture(tmp_path,monkeypatch);change(workspace,p);before=file_digest(old)
    conf['initial_cache_sha']='0'*64;(tmp_path/refresh.CONFIG).write_text(json.dumps(conf));
    with pytest.raises(refresh.RefreshError,match='initial_cache_sha_untrusted'):refresh.refresh_once(workspace,8)
    assert file_digest(old)==before and not (tmp_path/refresh.STATE).exists()


def test_crash_recovery_receipt_allows_only_sealed_sides(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);change(workspace,p);before=file_digest(old)
    (tmp_path/refresh.STATE).write_text(json.dumps(dict(schema=refresh.SCHEMA,visual_sha='',installed_sha=before,pending={'from':before,'to':'a'*64,'revision':8})))
    assert refresh.refresh_once(workspace,8)['status']=='installed'
    assert refresh._metadata(old)['revision']=='8'


def test_lock_deduplicates_and_releases(tmp_path):
    path=tmp_path/'lock'
    with refresh._exclusive(path) as first:
        assert first
        with refresh._exclusive(path) as second:assert not second
    with refresh._exclusive(path) as third:assert third


def test_controller_coalesces_revision_changes(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);c=refresh.GeometryRefreshController(workspace,debounce=.15,poll=.025);spawned=[]
    class Child:
        def poll(self):return None
        def terminate(self):pass
    def spawn(rev):spawned.append(rev);return Child()
    monkeypatch.setattr(c,'_spawn',spawn)
    c.start()
    try:
        change(workspace,p,revision=8);time.sleep(.03);change(workspace,p,revision=9);time.sleep(.04);change(workspace,p,revision=10)
        until=time.monotonic()+2
        while not spawned and time.monotonic()<until:time.sleep(.025)
        assert spawned==[10]
        for _ in range(3):c.request(10)
        time.sleep(.15);assert spawned==[10]
    finally:c.close()


def test_actual_api_routes_queue_without_heavy_refresh(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);change(workspace,p)
    from api.server import create_app
    from api.security import SecuritySettings
    from api.inspector import Catalog
    catalog=Catalog(tmp_path,fixture_roots={})
    monkeypatch.setattr(refresh.GeometryRefreshController,'_spawn',lambda *args:pytest.fail('must not launch before debounce'))
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings(),catalog=catalog),base_url='http://localhost') as client:
        status=client.get('/api/workspace/geometry-gaps/status');assert status.status_code==200
        assert status.json()['geometry_status']=='stale' and status.json()['workspace_revision']==8
        assert client.post('/api/workspace/geometry-gaps/refresh',json={'expected_revision':7}).status_code==409
        assert client.post('/api/workspace/geometry-gaps/refresh',json={'wrong':8}).status_code==400
        response=client.post('/api/workspace/geometry-gaps/refresh',json={'expected_revision':8})
        assert response.status_code==202 and response.json()['state']=='queued'
        assert refresh._metadata(old)['revision']=='7'


def test_wrong_visual_ledger_sha_fails_without_writes(tmp_path,monkeypatch):
    workspace,old,p,q,v,calls,conf=fixture(tmp_path,monkeypatch);change(workspace,p);before=file_digest(old)
    (tmp_path/'visual.json').write_text('{}')
    conf.update(visual_ledger='visual.json',visual_sha='0'*64)
    (tmp_path/refresh.CONFIG).write_text(json.dumps(conf))
    with pytest.raises(refresh.RefreshError,match='visual_ledger_sha_changed'):refresh.refresh_once(workspace,8)
    assert file_digest(old)==before and not (tmp_path/refresh.STATE).exists()


def test_archive_retention_preserves_original_and_unknown_files(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch);original=file_digest(old);baseline=old.read_bytes()
    for revision in range(8,14):
        change(workspace,p,revision=revision)
        before=file_digest(workspace);result=refresh.refresh_once(workspace,revision)
        assert result['status']=='installed' and file_digest(workspace)==before
        if revision==8:
            folder=tmp_path/'.geometry-gaps-history'
            unrelated=folder/'rev1-{}.sqlite'.format(original)
            unrelated.write_bytes(baseline)
            (folder/'other-cache.sqlite').write_bytes(b'unrelated')
    assert (folder/f'rev7-{original}.sqlite').read_bytes()==baseline
    assert {x.name.split('-')[0] for x in folder.glob('rev*.sqlite')}=={'rev1','rev7','rev11','rev12'}
    assert unrelated.read_bytes()==baseline and (folder/'other-cache.sqlite').read_bytes()==b'unrelated'
    assert result['archives_pruned']==1


def test_retention_does_not_remove_tampered_receipt_entry(tmp_path,monkeypatch):
    workspace,old,p,*_=fixture(tmp_path,monkeypatch)
    for revision in range(8,10):
        change(workspace,p,revision=revision);refresh.refresh_once(workspace,revision)
    folder=tmp_path/'.geometry-gaps-history';tampered=next(folder.glob('rev8-*.sqlite'))
    tampered.write_bytes(b'foreign replacement')
    for revision in range(10,14):
        change(workspace,p,revision=revision);refresh.refresh_once(workspace,revision)
    assert tampered.read_bytes()==b'foreign replacement'
