import json
import sqlite3
import zlib
from core.pipeline.fingerprints import fingerprint
from core.workspace.expected_punch_gaps import materialize, generate, page_gaps, cache_path, attach, items, refresh, producer
from core.workspace.recovery_plan import plan_page, pending_after_attempt
from test_expected_punch_effective_filter import fixture, assess


def sample(text='bad'):
    layout,page,candidate=fixture()
    page.update(page_ref='p')
    page['integration_context']['revision']='base'
    candidate.update(text=text,word_indices=[3],bbox=[50,20,60,23])
    record=dict(status='SHADOW',effective_page_sha256=fingerprint(page),
        candidates=[dict(candidate=candidate,disposition=assess(layout,page,candidate))])
    return page,record


def test_materialize_distinct_occurrence_and_qualified_semantics():
    p,r=sample()
    gaps=materialize(p,r)
    assert len(gaps)==1 and gaps[0]['diagnostic_only'] and not gaps[0]['delivery_blocking']
    assert gaps[0]['geometry_evidence']['disposition']['possible_value_ids']==['old']
    assert items(gaps,p['integration_context']['spatial_context'],True)[0]['bbox']==[50,20,60,23]
    assert not items(gaps,p['integration_context']['spatial_context'],False)[0]['boxes']
    p,r=sample('8,00p')
    gs=materialize(p,r)
    assert gs[0]['reason']=='qualified_punch_semantics_unverified'
    assert plan_page(p,geometry_gaps=gs)['tasks'][0]['status']=='manual'


def test_exact_dedup_and_stale():
    p,r=sample()
    c=r['candidates'][0]
    c['disposition']['covered']=True
    assert materialize(p,r)==[]
    c['disposition']['covered']=False
    p['entities']=[]
    assert materialize(p,r)==[]


def test_one_exact_read_independent_proofs():
    p,r=sample()
    r['candidates'][0]['candidate']['confidence']=45
    r['candidates'][0]['disposition'].update(priority='HIGH',disposition='UNRESOLVED_NEW_CANDIDATE')
    gs=materialize(p,r)
    p['gaps']=[dict(gs[0],gap_id='low',type='ocr_quality',reason='low_confidence_attendance_token')]
    plan=plan_page(p,geometry_gaps=gs)
    assert len(plan['tasks'])==1 and plan['tasks'][0]['action']=='reread_region'
    assert len(pending_after_attempt(plan,plan['tasks'][0]['task_id'],[])['unproved'])==2


def test_cache_exact_revision_and_page_hash(tmp_path,monkeypatch):
    p,r=sample()
    r.update(lot='lot',ref='p')
    workspace=tmp_path/'workspace.sqlite'
    with sqlite3.connect(workspace.as_uri()+'?mode=rwc',uri=True) as db:
        db.executescript('CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES("revision","7"); CREATE TABLE detail_projection(lot,ref,payload);')
        db.execute('INSERT INTO detail_projection VALUES(?,?,?)',('lot','p',zlib.compress(json.dumps(dict(page=p)).encode())))
    monkeypatch.setattr('core.workspace.expected_punch_gaps.assess_page',lambda *_:r)
    output=cache_path(workspace)
    assert generate(workspace,output,7,[r])['gaps']==1
    with sqlite3.connect(workspace.as_uri()+'?mode=rwc',uri=True) as db:
        assert len(page_gaps(db,'lot',p,7)[1])==1
        assert attach(db,8)=='stale'
        assert page_gaps(db,'lot',dict(p,changed=True),7)==('stale',[])



def test_actual_explorer_collection_filter(tmp_path):
    from types import SimpleNamespace
    from api.inspector import InspectorService
    from test_cluster_query import fixture
    workspace=tmp_path/'.workspace.sqlite'
    with sqlite3.connect(workspace) as db:
        fixture(db)
        db.executescript("create table metadata(key,value);insert into metadata values('schema',1);insert into metadata values('revision',236);alter table lots add column artifacts;update lots set id=id||'/artifacts';update pages set lot=lot||'/artifacts';update documents set lot=lot||'/artifacts';update explorer_projection set lot=lot||'/artifacts';")
    with sqlite3.connect(cache_path(workspace)) as db:
        db.executescript("CREATE TABLE metadata(key,value); CREATE TABLE candidate_pages(lot,ref,page_sha,gaps,count); INSERT INTO metadata VALUES('schema','nursind.geometry_gaps.v1'),('revision','236'); INSERT INTO candidate_pages VALUES('Blocco 1/A/artifacts','p0','fixture','[]',1);")
        db.executemany('INSERT INTO metadata VALUES(?,?)',[('producer',producer()),('identity','fixture')])
    service=InspectorService(SimpleNamespace(root=tmp_path,lots={f'Blocco 1/{x}':tmp_path for x in 'ABC'}),tmp_path/'state')
    query=dict(block='Blocco 1',collection='1',geometry_gap='1')
    reply=service.get('/api/explorer',query)
    assert reply.status==200 and reply.body['total']==1 and reply.body['rows'][0]['state']=='READY'
    assert reply.body['geometry_gap_status']=='current'
    rejected=service.post('/api/workspace/selection-edit/preview',dict(filters={'geometry_gap':'1'},revision=236))
    assert rejected.status==409
    group=service.get('/api/explorer',dict(query,group_by='document'))
    assert group.status==200 and group.body['group_total']==1
    with sqlite3.connect(workspace) as db:
        db.execute("UPDATE metadata SET value=237 WHERE key='revision'")
    assert service.get('/api/explorer',query).status!=200


def test_incremental_refresh_new_removed_and_changed(tmp_path,monkeypatch):
    p,r=sample()
    q=dict(p,page_ref='q')
    r.update(lot='lot',ref='p')
    workspace=tmp_path/'workspace.sqlite'
    def blob(page):return zlib.compress(json.dumps(dict(page=page)).encode())
    with sqlite3.connect(workspace) as db:
        db.executescript('CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES("revision","7"); CREATE TABLE detail_projection(lot,ref,payload);')
        db.executemany('INSERT INTO detail_projection VALUES(?,?,?)',[('lot','p',blob(p)),('lot','q',blob(q))])
    calls=[]
    def assessor(page,*_):
        calls.append(page['page_ref'])
        result=dict(r,effective_page_sha256=fingerprint(page))
        return result
    monkeypatch.setattr('core.workspace.expected_punch_gaps.assess_page',assessor)
    old=cache_path(workspace)
    generate(workspace,old,7,[r,dict(r,ref='q',effective_page_sha256=fingerprint(q),candidates=[])])
    assert calls==['p']
    with sqlite3.connect(workspace) as db:
        db.execute('UPDATE metadata SET value="8" WHERE key="revision"')
        db.execute('DELETE FROM detail_projection WHERE ref="q"')
        db.execute('INSERT INTO detail_projection VALUES(?,?,?)',('lot','new',blob(dict(p,page_ref='new'))))
    new=tmp_path/'refresh.sqlite'
    result=refresh(workspace,old,new,8)
    assert result==dict(revision=8,scanned=2,gaps=2,reused=1,changed=1,new=1,removed=1)
    assert calls==['p','new']
    with sqlite3.connect(old) as before,sqlite3.connect(new) as after:
        assert before.execute('SELECT * FROM candidate_pages WHERE ref="p"').fetchone()==after.execute('SELECT * FROM candidate_pages WHERE ref="p"').fetchone()
        assert after.execute('SELECT count(*) FROM census WHERE ref="q"').fetchone()[0]==0
    from contextlib import closing
    with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro',uri=True)) as db:
        assert attach(db,8)=='stale'
    # Keep both files; simulate the atomic activation on a separate fixture directory.
    import shutil
    fresh_dir=tmp_path/'activated'
    fresh_dir.mkdir()
    with closing(sqlite3.connect(workspace)) as src,closing(sqlite3.connect(fresh_dir/'workspace.sqlite')) as dst:src.backup(dst)
    shutil.copyfile(new,cache_path(fresh_dir/'workspace.sqlite'))
    with closing(sqlite3.connect((fresh_dir/'workspace.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        assert attach(db,8)=='current'
        assert len(page_gaps(db,'lot',p,8)[1])==1


def test_high_confidence_and_likely_represented_remain_semantic():
    p,r=sample()
    c=r['candidates'][0]
    c['candidate']['confidence']=45
    assert plan_page(p,geometry_gaps=materialize(p,r))['tasks'][0]['status']=='manual'
    c['disposition'].update(priority='HIGH',disposition='UNRESOLVED_NEW_CANDIDATE')
    c['candidate']['confidence']=99
    assert plan_page(p,geometry_gaps=materialize(p,r))['tasks'][0]['status']=='manual'
