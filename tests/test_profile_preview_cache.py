import time
from api.inspector import Catalog,InspectorService
from core.workspace.store import Workspace
from test_manual_period import setup


def wait(service,q):
    seen=[]
    for _ in range(200):
        reply=service.get('/api/explorer',q);seen.append(reply.status)
        if reply.status!=202:return reply,seen
        time.sleep(.025)
    raise AssertionError('preview did not finish')


def test_collection_profile_preview_roundtrip_and_revision(tmp_path):
    root=tmp_path/'runs';lot=root/'Blocco 1'/'A'/'artifacts';doc,_=setup(lot,pages=2,has_period=True,
       observations=[dict(type='event',day=12,time='14:00',direction='U')])
    workspace=Workspace(root/'.workspace.sqlite');key='Blocco 1/A/artifacts';workspace.import_lot(key,lot)
    from test_semantic_pipeline import publish,publish_parsed
    second=root/'Blocco 1'/'B'/'artifacts';publish(second);publish_parsed(second);workspace.import_lot('Blocco 1/B/artifacts',second)
    service=InspectorService(Catalog(root),tmp_path/'state')
    base={'block':'Blocco 1','collection':'1','stage':'effective'}
    production=service.get('/api/explorer',base);assert production.status==200
    before=workspace.status(key)['revision']
    query={**base,'profile_ai':'0'}
    alternate,seen=wait(service,query);assert alternate.status==200,alternate.body
    assert 202 in seen and alternate.body['preview'] is True
    assert alternate.body['total']==production.body['total']==3
    assert alternate.body['summary']['ready_events']!=production.body['summary']['ready_events']
    assert service.get('/api/explorer',query).body['generation']==alternate.body['generation']
    grouped=service.get('/api/explorer',{**query,'group_by':'lot'}).body
    assert sum(g['delivery_review_pages'] for g in grouped['groups'])==alternate.body['summary']['delivery_review_pages']
    facet=service.get('/api/explorer',{**query,'facets':'1'}).body
    assert sum(facet['facets']['delivery_state'].values())==3
    row=next(r for r in alternate.body['rows'] if r['lot']==key)
    detail=service.get('/api/explorer',{'lot':key,'doc':row['doc'],'page':str(row['page']),'stage':'effective','profile_ai':'0'})
    assert detail.status==200 and detail.body['row']['delivery_state']==row['delivery_state'] and detail.body['row']['events']==row['events']
    assert workspace.status(key)['revision']==before
    # An explicit fixture-only manual update invalidates the cached exact revision.
    ref=doc['pages'][0]['page_ref'];workspace.set_page_state(key,ref,'PARTIAL',expected=before)
    refreshed,seen=wait(service,query);assert refreshed.status==200 and 202 in seen
    assert refreshed.body['workspace_revision']!=before and refreshed.body['generation']!=alternate.body['generation']
    assert refreshed.body['preview_status']['reused']>=1
