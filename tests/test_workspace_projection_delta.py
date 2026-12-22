"""Manual mutations only rewrite different projection rows, atomically."""
import json
from core.workspace.store import Workspace
from test_manual_period import setup


TABLES = {'detail_projection': ('ref',), 'ready_projection': ('ref','entity_id'),
          'explorer_projection': ('ref','stage'), 'document_projection': ('doc',)}


def projection_snapshot(ws):
    with ws.transaction() as db:
        return {table: {tuple(r[k] for k in keys):tuple(r) for r in db.execute(
            f'SELECT * FROM {table} WHERE lot=?',('lot',))} for table,keys in TABLES.items()}


def test_manual_projection_writes_exact_delta_and_keeps_full_composition(tmp_path, monkeypatch):
    root=tmp_path/'lot'; doc,_=setup(root,has_period=True,pages=8)
    ws=Workspace(tmp_path/'workspace.sqlite'); ws.import_lot('lot',root)
    ref=doc['pages'][0]['page_ref']; key=doc['document_id']
    # No-op projection should not decode Parsed again, or write projection rows.
    with ws.transaction(write=True) as db:
        result=ws._compose(db,'lot',doc=key)
        total=db.total_changes
        with monkeypatch.context() as m:
            m.setattr(ws,'_baseline',lambda *a,**kw: (_ for _ in ()).throw(AssertionError('redundant baseline read')))
            ws._project(db,'lot',result)
        assert db.total_changes==total
        db.execute('CREATE TABLE projection_audit(table_name TEXT, operation TEXT)')
        for table in TABLES:
            for operation in ('INSERT','UPDATE','DELETE'):
                db.execute(f"CREATE TRIGGER audit_{table}_{operation} AFTER {operation} ON {table} "
                           f"BEGIN INSERT INTO projection_audit VALUES('{table}','{operation}'); END")
    before=projection_snapshot(ws)
    ready_before=len(before['ready_projection'])
    changed=ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    after=projection_snapshot(ws)
    expected={table:sum(before[table].get(k)!=after[table].get(k) for k in before[table].keys()|after[table].keys())
              for table in TABLES}
    with ws.transaction() as db:
        actual=dict(db.execute('SELECT table_name,count(*) FROM projection_audit GROUP BY table_name'))
    assert {table:actual.get(table,0) for table in TABLES}==expected
    # The previous strategy deleted and reinserted all READY events and wrote
    # detail + effective list rows for every page, even neighbours unchanged.
    old_writes=ready_before+len(after['ready_projection'])+2*len(doc['pages'])+1
    assert sum(actual.values()) < old_writes
    assert ws.page('lot',ref)['revision']==changed['revision']
    for document in ws.compose('lot')['documents']:
        for page in document['pages']:
            assert ws.page('lot',page['page_ref'])['page']==json.loads(json.dumps(page))
    # Recomposition must produce the exact same persisted projections, including
    # neighbour changes and READY removal/replacement.
    with ws.transaction(write=True) as db: db.execute('DELETE FROM projection_audit')
    ws.refresh('lot',workers=1,force=True)
    assert projection_snapshot(ws)==after
    with ws.transaction() as db:
        assert db.execute('SELECT count(*) FROM projection_audit').fetchone()[0]==0
    print('projection writes old/new',old_writes,sum(actual.values()),'by table',actual)


def test_edit_precompose_releases_writer_and_rejects_stale_snapshot(tmp_path, monkeypatch):
    import sqlite3
    import pytest
    root=tmp_path/'lot'; doc,_=setup(root,has_period=True,pages=2)
    ws=Workspace(tmp_path/'workspace.sqlite'); ws.import_lot('lot',root)
    ref=doc['pages'][0]['page_ref']; original=ws._compose; calls=[]
    def probe(db,*args,**kwargs):
        calls.append(True)
        if len(calls)==1:
            # On the expensive before-compose, a second connection must be
            # able to reserve the WAL writer (no competing writer is present).
            with sqlite3.connect(ws.path,timeout=.1) as other:
                other.execute('BEGIN IMMEDIATE')
                other.rollback()
        return original(db,*args,**kwargs)
    monkeypatch.setattr(ws,'_compose',probe)
    edited=ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    assert len(calls)==2
    before=ws.sources('lot'); revision=edited['revision']; snapshot=ws._edit_snapshot
    def stale(*args,**kwargs):
        result=snapshot(*args,**kwargs)
        with ws.transaction(write=True) as db:
            ws._record(db,'concurrent_fixture', 'lot')
        return result
    monkeypatch.setattr(ws,'_edit_snapshot',stale)
    with pytest.raises(ValueError,match='Workspace changed'):
        ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:14','direction':'E'},reason='PDF')
    assert ws.sources('lot')==before
    assert ws.page('lot',ref)['revision']==revision+1
    assert not any(e['type']=='event' and e['value']['event_time_hhmm']=='06:14' for e in ws.page('lot',ref)['page']['entities'])


def test_interactive_and_background_begin_wait_budgets(tmp_path, monkeypatch):
    from core.pipeline import sqlite_lock
    ws=Workspace(tmp_path/'workspace.sqlite'); ws.initialize()
    observed=[]; begin=sqlite_lock.begin_immediate
    def track(db,**kw):
        observed.append(kw['max_wait']); return begin(db,**kw)
    monkeypatch.setattr(sqlite_lock,'begin_immediate',track)
    with ws.transaction(write=True,interactive=True): pass
    with ws.transaction(write=True): pass
    with ws.transaction(): pass
    assert observed==[4,180]
