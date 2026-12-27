import json
import sqlite3
from core.workspace.cluster_query import cluster_query,SCHEMA


def fixture(db):
    db.row_factory=sqlite3.Row
    db.executescript('''create table pages(lot,ref,doc,number,ordinal,employee,filename,payload);
    create table documents(lot,id,payload); create table lots(id,manifest);
    create table explorer_projection(lot,ref,stage,ready,open_gaps,ai_missing,period_eligible,payload);''')
    for i,lot in enumerate(('Blocco 1/A','Blocco 1/B','Blocco 1/C','Blocco 1/B')):
        ref=f'p{i}';doc=f'd{i}';page={'geometry':{'layout_revision':'layout'},'page_record':{'source_digest':'source'}}
        if i==2:page['geometry']['layout_revision']='changed'
        db.execute('insert into pages values(?,?,?,?,?,?,?,?)',(lot,ref,doc,1,1,'X',doc,json.dumps(page)))
        db.execute('insert into documents values(?,?,?)',(lot,doc,'{}'))
        if i!=3:db.execute('insert into lots values(?,?)',(lot,json.dumps({'parser':{'parser_fingerprint':'parser'}})))
        payload={'doc':doc+'.json','page':1,'name':doc,'employee':'X','state':'READY' if i==0 else 'REVIEW_REQUIRED','events':i,'calendar':[{'period':'2026-03'}] if i<2 else [],'issues':[],'operational_issues':[]}
        db.execute('insert into explorer_projection values(?,?,?,?,?,?,?,?)',(lot,ref,'effective',i,0,0,0,json.dumps(payload)))
    db.commit()


def test_cluster_cross_lot_live_counts_and_stale(tmp_path):
    side=tmp_path/'membership.sqlite'
    with sqlite3.connect(side) as s:
        s.executescript('create table metadata(key,value);create table groups(id,label,cohesion);create table membership(lot,page_ref,layout_revision,source_digest,parser_fingerprint,group_id,similarity);')
        s.executemany('insert into metadata values(?,?)',[('schema',SCHEMA),('block','Blocco 1'),('report_identity','frozen'),('workspace_revision','235')]);s.execute('insert into groups values(?,?,?)',('g','Group',.9))
        s.executemany('insert into membership values(?,?,?,?,?,?,?)',[(f'Blocco 1/{lot}',f'p{i}','layout','source','parser','g',.9) for i,lot in enumerate('ABC')])
    lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C'];query={'group_by':'cluster'}
    with sqlite3.connect(':memory:',uri=True) as db:
        fixture(db);r=cluster_query(db,lots,query,236,side,'Blocco 1');assert r['total']==4
        assert r['cluster_status']=='historical';assert {g['key']:g['pages'] for g in r['groups']}=={'g':2,'@stale':1,'@ungrouped':1}
        assert r['groups'][0]['representative']['lot'] in lots
        db.execute('detach database clusters')
        p=cluster_query(db,lots,{'cluster_id':'g','limit':1,'name':'d1'},236,side,'Blocco 1');assert p['total']==1 and p['rows'][0]['lot']=='Blocco 1/B'
    with sqlite3.connect(':memory:',uri=True) as db:
        fixture(db);r=cluster_query(db,lots,query,236,tmp_path/'missing.sqlite','Blocco 1');assert r['cluster_status']=='pending' and r['groups'][0]['pages']==4


def test_inspector_cluster_entrypoint_pending(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from api.inspector import InspectorService
    import core.workspace.cluster_query as clusters
    db_path=tmp_path/'.workspace.sqlite'
    with sqlite3.connect(db_path) as db:
        fixture(db);db.executescript("create table metadata(key,value);insert into metadata values('schema',1);insert into metadata values('revision',236);alter table lots add column artifacts;update lots set id=id||'/artifacts';update pages set lot=lot||'/artifacts';update documents set lot=lot||'/artifacts';update explorer_projection set lot=lot||'/artifacts';")
    monkeypatch.setattr(clusters,'membership_path',lambda:tmp_path/'not-published.sqlite')
    catalog=SimpleNamespace(root=tmp_path,lots={f'Blocco 1/{x}':tmp_path for x in 'ABC'})
    service=InspectorService(catalog,tmp_path/'state')
    reply=service.get('/api/explorer',{'block':'Blocco 1','group_by':'cluster','limit':'1'})
    assert reply.status==200 and reply.body['groups'][0]['label']=='Non raggruppate'
    assert reply.body['total']==4
    groups=service.get('/api/explorer',{'block':'Blocco 1','collection':'1','group_by':'document'})
    assert groups.status==200 and groups.body['group_total']==4
    pages=service.get('/api/explorer',{'block':'Blocco 1','collection':'1','sort':'events','limit':'1'})
    assert pages.status==200 and pages.body['total']==4 and pages.body['rows'][0]['events']==3
    focus=service.get('/api/explorer',{'block':'Blocco 1','collection':'1','sort':'events','focus_lot':'Blocco 1/C/artifacts','focus':'d2.json','number':'1','limit':'1'})
    facets=service.get('/api/explorer',{'block':'Blocco 1','collection':'1','facets':'1'})
    assert facets.body['facets']['year']['2026']==2 and facets.body['facets']['month']['03']==2
    assert sum(facets.body['facets']['cluster'].values())==4
    assert focus.body['position']==1 and focus.body['previous']['doc']=='d3.json' and focus.body['next']['doc']=='d1.json'
    assert service.get('/api/explorer',{'block':'Blocco 2','group_by':'cluster'}).status==409


def test_source_only_revision_journal_avoids_identity_rescan():
    from core.workspace.cluster_query import identity_rechecks
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE changes(revision INTEGER,action TEXT,lot TEXT)')
        db.executemany('INSERT INTO changes VALUES(?,?,?)',[(236,'review','A'),(237,'sync_parsed','B')])
        meta={'workspace_revision':'235'}
        assert identity_rechecks(db,['A','B'],meta,236)==[]
        assert identity_rechecks(db,['A','B'],meta,237)==['B']
        assert identity_rechecks(db,['A','B'],meta,238)==['A','B']


def test_imported_search_scope_paginates_and_excludes_stale_or_missing(tmp_path):
    from types import SimpleNamespace
    from api.inspector import InspectorService
    db_path=tmp_path/'.workspace.sqlite'
    with sqlite3.connect(db_path) as db:
        fixture(db);db.executescript("create table metadata(key,value);insert into metadata values('schema',1);insert into metadata values('revision',236);alter table lots add column artifacts;update lots set id=id||'/artifacts';update pages set lot=lot||'/artifacts';update documents set lot=lot||'/artifacts';update explorer_projection set lot=lot||'/artifacts';")
    catalog=SimpleNamespace(root=tmp_path,lots={f'Blocco 1/{x}/artifacts':tmp_path for x in 'ABC'})
    service=InspectorService(catalog,tmp_path/'state')
    route='/api/workspace/search-collection'
    started=service.post(route,dict(action='start',block='Blocco 1',title='test',total=3,workspace_revision=235))
    assert started.status==201
    key=started.body['id']
    rows=[dict(lot=f'Blocco 1/{lot}/artifacts',page_ref=ref,layout_revision='layout',source_digest='source',parser_fingerprint='parser') for lot,ref in [('A','p0'),('C','p2'),('B','missing')]]
    assert service.post(route,dict(action='append',id=key,rows=rows)).body['received']==3
    assert service.post(route,dict(action='append',id=key,rows=rows)).body['received']==3
    assert service.post(route,dict(action='finish',id=key)).status==200
    q=dict(block='Blocco 1',collection='1',search_id=key,limit='1')
    result=service.get('/api/explorer',q)
    assert result.status==200 and result.body['total']==1 and result.body['rows'][0]['ref']=='p0'
    info=result.body['search_scope'];assert (info['verified'],info['stale'],info['missing'])==(1,1,1)
    grouped=service.get('/api/explorer',dict(q,group_by='lot'));assert grouped.body['total']==1 and grouped.body['group_total']==1


def test_collection_gap_types_and_ai_review_across_pages_and_facets():
    lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C']
    with sqlite3.connect(':memory:',uri=True) as db:
        fixture(db)
        for i,updates in enumerate((
            dict(page_kind='attendance',review_status='ok',residual_gaps=[
                {'reason':'missing_event; missing_direction'}, {'reason':'missing_event'},
            ]),
            dict(page_kind='attendance',review_status='partial',issues=[
                {'source':'gap','kind':'ambiguous_ocr_clock_token','count':3},
                {'source':'ai','kind':'review_pending','count':1},
            ]),
            dict(page_kind='summary',review_status='not_reviewed',residual_gaps=[{'reason':'missing_event'}]),
            dict(page_kind='attendance',event_coverage={'review_status':'ok','observed_ai':0}),
        )):
            ref=f'p{i}'
            raw=db.execute('SELECT payload FROM explorer_projection WHERE ref=?',(ref,)).fetchone()[0]
            db.execute('UPDATE explorer_projection SET payload=? WHERE ref=?',(json.dumps(json.loads(raw)|updates),ref))

        def run(**q):
            try:
                return cluster_query(db,lots,q,236,None,'Blocco 2')
            finally:
                db.execute('DROP TABLE empty_membership')
                db.execute('DROP TABLE empty_groups')

        selection=json.dumps(['gap:missing_event','gap:ambiguous_ocr_clock_token'])
        assert {row['ref'] for row in run(gap_types=selection)['rows']}=={'p0','p1','p2'}
        assert {row['ref'] for row in run(gap_types=selection,ai_review='reviewed')['rows']}=={'p0','p1'}
        assert {row['ref'] for row in run(ai_review='complete')['rows']}=={'p0','p3'}
        assert {row['ref'] for row in run(ai_review='incomplete')['rows']}=={'p1'}
        assert {row['ref'] for row in run(ai_review='unreviewed')['rows']}=={'p2'}
        assert run(ai_review='reviewed',group_by='category')['groups'][0]['pages']==3
        filtered=run(gap_types=selection,ai_review='reviewed',group_by='category')
        assert filtered['total']==2 and filtered['summary']['pages']==4
        facets=run(facets='1',page_kind='attendance',gap_types=json.dumps(['gap:missing_event']))
        assert facets['review_filters'] is True
        assert facets['facets']['gap_type']=={
            'gap:missing_event':1,'gap:missing_direction':1,'gap:ambiguous_ocr_clock_token':1,'ai:review_pending':1,
        }


def test_geometry_subtype_keeps_existing_geometry_scope(monkeypatch):
    import core.workspace.cluster_query as module

    with sqlite3.connect(':memory:',uri=True) as db:
        fixture(db)
        db.executescript("""
            ATTACH DATABASE ':memory:' AS geometry_gaps;
            CREATE TABLE geometry_gaps.metadata(key,value);
            INSERT INTO geometry_gaps.metadata VALUES ('identity','fixture');
            CREATE TABLE geometry_gaps.candidate_pages(lot,ref,count,gaps);
        """)
        for i,reason in enumerate(('suspected_unrecognized_punch','qualified_punch_semantics_unverified')):
            lot=f'Blocco 1/{"AB"[i]}'
            db.execute('INSERT INTO geometry_gaps.candidate_pages VALUES (?,?,?,?)',
                       (lot,f'p{i}',1,json.dumps([{'reason':reason}])))
        monkeypatch.setattr(module,'attach_geometry',lambda *_:'current')
        result=module.cluster_query(db,['Blocco 1/A','Blocco 1/B'],{
            'geometry_gap':'1','geometry_kind':'qualified_punch_semantics_unverified',
        },236,None,'Blocco 2')
        assert [row['ref'] for row in result['rows']]==['p1']
        assert result['generation'].endswith(':geometry:fixture')


def test_group_path_three_dimensions_and_unknown_period():
    lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C']
    def run(q):
        with sqlite3.connect(':memory:',uri=True) as db:
            fixture(db)
            return cluster_query(db,lots,q,236,None,'Blocco 1')
    assert {g['key']:g['pages'] for g in run({'group_by':'year'})['groups']}=={'2026':2,'@unknown':2}
    path=[['year','2026'],['month','03'],['lot','Blocco 1/A']]
    result=run({'group_path':json.dumps(path)})
    assert result['total']==1 and result['rows'][0]['ref']=='p0'
    assert run({'group_path':json.dumps(path),'year':'2025'})['total']==0
    assert run({'source':'review'})['total']==0


def test_exact_group_sibling_navigation_across_batches():
    with sqlite3.connect(':memory:',uri=True) as db:
        fixture(db)
        for i in range(52):
            value=dict(doc=f'doc{i:02}.json',page=1,name=f'Name{i:02}',employee='Synthetic',state='READY',events=0,calendar=[],issues=[],operational_issues=[])
            db.execute('INSERT INTO explorer_projection VALUES (?,?,?,?,?,?,?,?)',('Blocco 1/A',f'extra{i}', 'effective',0,0,0,0,json.dumps(value)))
        expected=json.dumps(['Blocco 1/A','doc39.json'],separators=(',',':'))
        result=cluster_query(db,['Blocco 1/A'],{'group_by':'document','focus_group':expected},236,None,'Blocco 1')
        nav=result['group_navigation'];assert nav['total']==53 and nav['position']==40
        assert json.loads(nav['previous']['key'])[-1]=='doc38.json' and json.loads(nav['next']['key'])[-1]=='doc40.json'


def test_all_seven_group_dimensions_in_cyclic_orders(tmp_path):
    side=tmp_path/'membership.sqlite'
    with sqlite3.connect(side) as s:
        s.executescript('CREATE TABLE metadata(key,value); CREATE TABLE groups(id,label,cohesion); CREATE TABLE membership(lot,page_ref,layout_revision,source_digest,parser_fingerprint,group_id,similarity);')
        s.executemany('INSERT INTO metadata VALUES (?,?)',[('schema',SCHEMA),('block','Blocco 1'),('report_identity','fixture'),('workspace_revision','236')]);s.execute('INSERT INTO groups VALUES (?,?,?)',('g','Group',.9))
        s.executemany('INSERT INTO membership VALUES (?,?,?,?,?,?,?)',[(f'Blocco 1/{lot}',f'p{i}','layout','source','parser','g',.9) for i,lot in enumerate('AB')])
    lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C'];dimensions=['lot','employee','document','category','year','month','cluster']
    expected=[]
    for i,lot in enumerate(('A','B','C','B')):
        key=f'Blocco 1/{lot}';periods=['2026-03'] if i==0 else ['2026-03','2026-04'] if i==1 else []
        expected.append(dict(ref=f'p{i}',lot=key,employee='e0' if i<2 else '@unassigned',document=json.dumps([key,f'd{i}.json'],separators=(',',':')),category='attendance' if i<2 else 'summary',year='2026' if periods else '@unknown',month='03' if i==0 else '@multiple' if i==1 else '@unknown',cluster='g' if i<2 else '@ungrouped'))
    def run(q):
        with sqlite3.connect(':memory:',uri=True) as db:
            fixture(db)
            for i,r in enumerate(expected):
                payload=json.loads(db.execute('SELECT payload FROM explorer_projection WHERE ref=?',(r['ref'],)).fetchone()[0]);payload.update(employee_id='e0' if i<2 else '',page_kind=r['category'],calendar=[{'period':p} for p in (['2026-03'] if i==0 else ['2026-03','2026-04'] if i==1 else [])]);db.execute('UPDATE explorer_projection SET payload=? WHERE ref=?',(json.dumps(payload),r['ref']))
            return cluster_query(db,lots,q,236,side,'Blocco 1')
    from collections import Counter
    for start in range(7):
        order=dimensions[start:]+dimensions[:start];active=expected;path=[]
        for dim in order:
            q={'group_by':dim,'group_path':json.dumps(path)};result=run(q)
            assert {g['key']:g['pages'] for g in result['groups']}==dict(Counter(r[dim] for r in active)),(order,dim)
            path.append([dim,expected[0][dim]]);active=[r for r in active if r[dim]==expected[0][dim]]
        selected=run({'group_path':json.dumps(path)});assert selected['total']==1 and selected['rows'][0]['ref']=='p0'


def test_category_disjunctive_facets_and_multi_or_and_other_filters():
    lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C']
    def run(q):
        with sqlite3.connect(':memory:',uri=True) as db:
            fixture(db)
            for i,category in enumerate(('attendance','cover','summary','attendance')):
                payload=json.loads(db.execute('SELECT payload FROM explorer_projection WHERE ref=?',(f'p{i}',)).fetchone()[0]);payload['page_kind']=category;db.execute('UPDATE explorer_projection SET payload=? WHERE ref=?',(json.dumps(payload),f'p{i}'))
            return cluster_query(db,lots,q,236,None,'Blocco 1')
    one=run({'page_kind':'attendance','facets':'1'});assert one['category_multi'] is True
    assert one['facets']['category']=={'attendance':2,'cover':1,'summary':1}
    assert sum(one['facets']['state'].values())==2
    multi={'page_kinds':json.dumps(['attendance','cover']),'page_kind':'attendance'}
    assert run(multi)['total']==3
    assert run({**multi,'collection_lot':'Blocco 1/B'})['total']==2
    assert run({**multi,'year':'2026'})['total']==2
    assert run({**multi,'year':'2026','facets':'1'})['facets']['category']=={'attendance':1,'cover':1}
    grouped=run({**multi,'group_by':'category'});assert {g['key']:g['pages'] for g in grouped['groups']}=={'attendance':2,'cover':1}
    assert run({**multi,'group_path':json.dumps([['category','summary']])})['total']==0
    assert run({**multi,'group_path':json.dumps([['category','cover']])})['total']==1
    assert run({'page_kinds':'[]'})['total']==4
