"""Source separation, real canonical merge, reversible period and incremental queries."""
from pathlib import Path
import sqlite3

import pytest

from core.workspace.store import Workspace
from core.workspace.composition import Profile
from core.integration.ai_review_state import INPUT
from core.semantic.publication import read_documents
from test_manual_period import setup
from test_semantic_pipeline import publish, publish_parsed, REF


def workspace(tmp_path):
    ws = Workspace(tmp_path/'workspace.sqlite')
    ws.initialize()
    return ws


def test_import_matches_existing_merge_and_keeps_source_files_immutable(tmp_path):
    root = tmp_path/'lot'
    original, info = setup(root,pages=2)
    raw = (root/INPUT).read_bytes()
    old_effective = list(read_documents(root,'effective'))
    ws = workspace(tmp_path)
    ws.import_lot('lot',root)
    assert ws.compose('lot')['documents'] == old_effective
    assert ws.pages('lot',missing_period=True)['total']==2
    assert ws.pages('lot')['summary']['ready_events']==0
    before = ws.page('lot',original['pages'][0]['page_ref'])
    result = ws.set_period('lot',original['pages'][0]['page_ref'],'2020-11',expected=before['revision'])
    assert result['parsed']==before['parsed']
    assert result['coverage']['represented']==1
    assert result['coverage']['not_recovered_reasons']=={'missing_day':1}
    assert result['ready']>=1
    assert ws.pages('lot',missing_period=True)['total']==1
    assert ws.pages('lot')['summary']['ready_events']==result['ready']
    assert ws.page('lot',original['pages'][1]['page_ref'])['ready']==0
    assert ws.page('lot',original['pages'][0]['page_ref'],Profile(manual=False))['ready']==0
    with pytest.raises(ValueError,match='Workspace changed'):
        ws.set_active('lot',result['source_id'],False,expected=before['revision'])
    revoked = ws.set_active('lot',result['source_id'],False,expected=result['revision'])
    assert revoked['ready']==0 and revoked['coverage']['represented']==0
    assert ws.pages('lot',missing_period=True)['total']==2
    assert ws.set_active('lot',result['source_id'],True)['ready']==result['ready']
    assert list(read_documents(root,'parsed'))==[original]
    assert list(read_documents(root,'effective'))==old_effective
    assert (root/INPUT).read_bytes()==raw
    assert not (root/'integration/history.json').exists()
    with sqlite3.connect(ws.path) as db:
        assert db.execute('SELECT count(*) FROM parsed_entities').fetchone()[0]>0
        assert db.execute('SELECT count(*) FROM sources WHERE kind=\'history\'').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM page_projection').fetchone()[0]==2


def test_parser_candidate_with_known_day_time_direction_recovered_by_manual_period(tmp_path):
    root = tmp_path/'lot'
    publish(root,has_period=False)
    publish_parsed(root)
    ws = workspace(tmp_path)
    ws.import_lot('lot',root)
    before = ws.page('lot',REF)
    assert before['period']['eligible']
    result = ws.set_period('lot',REF,'2020-11',expected=before['revision'])
    event, = [e for e in result['page']['entities'] if e['type']=='event']
    assert event['value']['event_ts']=='2020-11-12 14:00:00'
    assert event['attribute_provenance']['date']['origin']=='manual_integration'
    assert event['attribute_provenance']['time']['origin']=='parser'
    assert ws.page('lot',REF,Profile(period_recovery=False))['ready']==0
    assert ws.set_active('lot',result['source_id'],False)['ready']==0


def test_alternative_ai_page_is_stored_inactive_and_can_be_switched(tmp_path):
    import json
    root = tmp_path/'lot'
    original,_ = setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    ws = workspace(tmp_path)
    ws.import_lot('lot',root)
    payload=json.loads((root/INPUT).read_text())
    payload['source']['run_id']='alternative'
    payload['pages'][0]['observations'][0]['time']='19:00'
    result=ws.import_ai('lot',payload)
    ident,=result['sources']
    sources=ws.sources('lot')
    assert len(sources)==2 and sum(s['active'] for s in sources)==1
    assert not next(s for s in sources if s['id']==ident)['active']
    with pytest.raises(ValueError,match='Multiple active AI readings'):
        ws.set_active('lot',ident,True)
    switched=ws.set_active('lot',ident,True,replace=True)
    clocks={e['value']['event_time_hhmm'] for e in switched['page']['entities'] if e['type']=='event'}
    assert '19:00' in clocks and '18:00' not in clocks
    assert ws.pages('lot')['summary']['ready_events']==switched['ready']


def test_manual_revision_overrides_ai_without_editing_source(tmp_path):
    root=tmp_path/'lot'
    original,_=setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    ref=original['pages'][0]['page_ref']
    before=ws.page('lot',ref)
    target=next(e for e in before['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='18:00')
    after=ws.edit_event('lot',ref,'UPDATE',{'time':'18:05'},target['id'],'Verified on PDF',expected=before['revision'])
    assert any(e['id']==target['id'] and e['value']['event_time_hhmm']=='18:05' for e in after['page']['entities'])
    assert after['coverage']['represented_manual_override']==1
    assert after['sources'][0]['payload']==before['sources'][0]['payload']
    correction=next(s for s in after['sources'] if s['origin']=='manual')
    reverted=ws.set_active('lot',correction['id'],False,expected=after['revision'])
    assert reverted['page']==before['page']


def test_workspace_review_and_profile(tmp_path):
    root=tmp_path/'lot'
    original,_=setup(root,pages=2)
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    ref=original['pages'][0]['page_ref']
    before=ws.page('lot',ref)
    after=ws.set_review('lot',ref,True,expected=before['revision'])
    assert any(g['status']=='MANUAL_CLOSED' for g in after['page']['gaps'])
    after=ws.set_review('lot',ref,False,expected=after['revision'])
    assert not any(g['status']=='MANUAL_CLOSED' for g in after['page']['gaps'])
    ws.save_profile('lot','No AI',{'ai':False},expected=after['revision'])
    assert ws.profiles('lot')['No AI']['ai'] is False


def test_projection_contains_only_ready_events_and_updates_incrementally(tmp_path):
    root=tmp_path/'lot'
    original,_=setup(root,pages=2)
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    ref=original['pages'][0]['page_ref']
    result=ws.set_period('lot',ref,'2020-11')
    with ws.transaction() as db:
        assert db.execute('SELECT count(*) FROM ready_projection WHERE lot=?',('lot',)).fetchone()[0]==result['ready']
    ws.set_active('lot',result['source_id'],False)
    with ws.transaction() as db:
        assert db.execute('SELECT count(*) FROM ready_projection WHERE lot=?',('lot',)).fetchone()[0]==0


def test_original_explorer_reads_live_sources_without_effective_manifest(tmp_path):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    root=tmp_path/'Block'/'lot'
    original,_=setup(root)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.initialize()
    ws.import_lot('Block/lot',root)
    # A missing/stale legacy publication must not affect the new contract.
    (root/'effective/run_manifest.json').unlink()
    ref=original['pages'][0]['page_ref']
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        query={'lot':'Block/lot','stage':'effective'}
        rows=client.get('/api/explorer',params=query)
        assert rows.status_code==200,rows.text
        assert rows.json()['workspace'] and rows.json()['total']==1
        detail=client.get('/api/explorer',params={**query,'doc':'card.json','page':1})
        assert detail.status_code==200,detail.text
        assert detail.json()['semantic']['parsed']['layout_matches']
        assert detail.json()['manual_period']['eligible']
        revision=detail.json()['workspace_revision']
        saved=client.post('/api/workspace/period',json={'lot':'Block/lot','ref':ref,'period':'2020-11','revision':revision})
        assert saved.status_code==201,saved.text
        detail=client.get('/api/explorer',params={**query,'doc':'card.json','page':1})
        assert detail.status_code==200,detail.text
        assert any(i.get('pairing_status')=='READY' for i in detail.json()['semantic']['effective']['items'])
        assert not (root/'effective/run_manifest.json').exists()


def test_sync_preserves_original_reading_and_quarantines_changed_revision(tmp_path):
    root=tmp_path/'Block'/'lot'
    original,_=setup(root)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.initialize()
    ws.import_lot('Block/lot',root)
    old=ws.sources('Block/lot')
    publish(root,has_period=True,resolved=True)
    publish_parsed(root)
    result=ws.sync_lot('Block/lot')
    assert result['changed'] and result['detached']==1
    assert ws.detached('Block/lot')[0]['payload']==old[0]['payload']
    assert ws.pages('Block/lot')['summary']['ready_events']==2
    assert not ws.sync_lot('Block/lot')['changed']


def test_delivery_uses_workspace_not_effective_and_reuses_employee_counts(tmp_path):
    import json
    from core.workspace.delivery import build_lot
    block=tmp_path/'Block'
    root=block/'City'/'artifacts'
    setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.initialize()
    lot='Block/City/artifacts'
    ws.import_lot(lot,root)
    (root/'scan').mkdir()
    (root/'scan/included.index.json').write_text(json.dumps({'root_id':'root','files':{'card':{
        'file_name':'card.pdf','employee':'Test','employee_id':'employee','drive_path':'City/Test/card.pdf'}}}))
    (root/'documents/included_documents.index.json').write_text(json.dumps({'files':{'card':{'outputs':{'doc_json':'docs/card.json'}}}}))
    (root/'documents/excluded_documents.index.json').write_text(json.dumps({'files':{}}))
    (block/'City/pipeline.json').write_text(json.dumps({'pipeline':{'base_output_dir':str(root)},'drive':{'root_id':'root'}}))
    (block/'indice.json').write_text(json.dumps({'runs':[{'config':'City/pipeline.json','criterio':'M P N'}]}))
    (root/'effective/run_manifest.json').unlink()
    before=build_lot(ws,lot,tmp_path,publish=False)
    assert before['total_shifts']==1
    assert before['employees_recomputed']==1
    again=build_lot(ws,lot,tmp_path,publish=False)
    assert again['total_shifts']==1 and again['employees_recomputed']==0
    receipt=build_lot(ws,lot,tmp_path)
    assert receipt['total_shifts']==1 and receipt['revision']==before['revision']
    folder=tmp_path/receipt['output']/'City'
    assert (folder/'conteggi.xlsx').is_file()
    assert (folder/'lacune_file.pdf').is_file()
    assert not (root/'effective/run_manifest.json').exists()
