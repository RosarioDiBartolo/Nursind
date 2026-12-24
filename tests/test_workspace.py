"""Source separation, real canonical merge, reversible period and incremental queries."""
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


def test_parser_sync_prefers_runs_wide_workspace(tmp_path, monkeypatch):
    from core.workspace import store

    runs = tmp_path / 'runs'
    block = runs / 'block'
    root = block / 'lot' / 'artifacts'
    root.mkdir(parents=True)
    for parent in (runs, block):
        (parent / '.workspace.sqlite').touch()
    registered = {runs / '.workspace.sqlite': 'block/lot/artifacts',
                  block / '.workspace.sqlite': 'lot/artifacts'}

    class RegisteredWorkspace:
        def __init__(self, path):
            self.path = path

        def has_lot(self, lot):
            return registered.get(self.path) == lot

        def sync_lot(self, lot):
            return self.path, lot

    monkeypatch.setattr(store, 'Workspace', RegisteredWorkspace)
    assert store.sync_registered(root) == (runs / '.workspace.sqlite', 'block/lot/artifacts')
    registered.pop(runs / '.workspace.sqlite')
    assert store.sync_registered(root) == (block / '.workspace.sqlite', 'lot/artifacts')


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
    assert all(s['id']!=result['source_id'] for s in ws.sources('lot'))
    with pytest.raises(KeyError):
        ws.set_active('lot',result['source_id'],True)
    assert ws.set_period('lot',original['pages'][0]['page_ref'],'2020-11')['ready']==result['ready']
    assert list(read_documents(root,'parsed'))==[original]
    assert list(read_documents(root,'effective'))==old_effective
    assert (root/INPUT).read_bytes()==raw
    assert not (root/'integration/history.json').exists()
    with sqlite3.connect(ws.path) as db:
        assert db.execute('SELECT count(*) FROM parsed_entities').fetchone()[0]>0
        assert db.execute('SELECT count(*) FROM sources WHERE kind=\'history\'').fetchone()[0]==1
        assert db.execute("SELECT count(*) FROM explorer_projection WHERE stage='effective'").fetchone()[0]==2


def test_page_groups_count_filtered_rows_before_pagination_and_keep_lot_assignments(tmp_path):
    root = tmp_path / 'fixture'
    original, _ = setup(root, pages=2)
    ws = workspace(tmp_path)
    ws.import_lot('block/a', root)
    ws.import_lot('block/b', root)
    ws.set_period('block/a', original['pages'][0]['page_ref'], '2020-11')
    scope = ['block/b', 'block/a', 'block/b']
    first = ws.pages(scope, missing_period=True, group_by='document', limit=1)
    second = ws.pages(scope, missing_period=True, group_by='document', limit=1, offset=1,
                      expected=first['revision'])
    assert first['total'] == second['total'] == 2
    assert first['summary']['pages'] == 4
    assert first['filtered_summary']['pages'] == 3
    assert [(result['rows'][0]['lot'], result['rows'][0]['pages'])
            for result in (first, second)] == [('block/a', 1), ('block/b', 2)]
    assert ws.pages(scope, group_by='lot')['total'] == 2
    assert ws.pages(scope, missing_period=True)['total'] == 3
    with pytest.raises(ValueError, match='Workspace changed'):
        ws.pages(scope, group_by='document', expected=first['revision'] - 1)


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


def test_sync_preserves_original_reading_on_same_pdf(tmp_path):
    root=tmp_path/'Block'/'lot'
    original,_=setup(root)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.initialize()
    ws.import_lot('Block/lot',root)
    old=ws.sources('Block/lot')
    publish(root,has_period=True,resolved=True)
    publish_parsed(root)
    result=ws.sync_lot('Block/lot')
    assert result['changed'] and result['detached']==0
    assert ws.sources('Block/lot')==old
    assert not ws.detached('Block/lot')
    assert ws.pages('Block/lot')['summary']['ready_events']==3
    assert not ws.sync_lot('Block/lot')['changed']
    publish(root, has_period=True, resolved=True, source_digest='different-pdf')
    publish_parsed(root)
    changed=ws.sync_lot('Block/lot')
    assert changed['detached']==1
    assert ws.detached('Block/lot')[0]['payload']==old[0]['payload']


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
    from conftest import declare_lot
    declare_lot(block, 'City', 'root', counting_rule='M P N')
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


def test_production_page_reads_never_recompose_and_writes_refresh_cache(tmp_path,monkeypatch):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    root=tmp_path/'Block'/'lot'
    original,_=setup(root,pages=2)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.import_lot('Block/lot',root)
    ref=original['pages'][0]['page_ref']
    with ws.transaction() as db:
        expected=ws._page_result(db,'Block/lot',ref,ws._compose(db,'Block/lot',doc=original['document_id']))
    def forbidden(*args,**kwargs):
        raise AssertionError('Production detail must not compose')
    with monkeypatch.context() as m:
        m.setattr(Workspace,'_compose',forbidden)
        assert ws.page('Block/lot',ref)==expected
        with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
            response=client.get('/api/explorer',params={'lot':'Block/lot','stage':'effective','doc':'card.json','page':1})
            assert response.status_code==200,response.text
    result=ws.set_period('Block/lot',ref,'2020-11')
    assert ws.page('Block/lot',ref)['page']==result['page']
    assert ws.page('Block/lot',ref,Profile(manual=False))['ready']==0
    ws.set_active('Block/lot',result['source_id'],False)
    with monkeypatch.context() as m:
        m.setattr(Workspace,'_compose',forbidden)
        assert ws.page('Block/lot',ref)['ready']==0


def test_import_block_is_resumable_and_never_reimports_existing_sources(tmp_path):
    from core.workspace.migrate import import_block
    a=tmp_path/'Block'/'A'/'artifacts'
    b=tmp_path/'Block'/'B'/'artifacts'
    doc,_=setup(a)
    (b/'documents/docs').mkdir(parents=True)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    first=import_block(ws,tmp_path,'Block')
    assert first['counts']['imported']==1
    assert first['counts']['missing_parsed']==1
    lot='Block/A/artifacts'
    result=ws.set_period(lot,doc['pages'][0]['page_ref'],'2020-11')
    second=import_block(ws,tmp_path,'Block')
    assert second['counts']['already_current']==1
    assert ws.page(lot,doc['pages'][0]['page_ref'])['ready']==result['ready']
    assert any(s['id']==result['source_id'] and s['active'] for s in ws.sources(lot))
    with ws.transaction(write=True) as db:
        db.execute("UPDATE lots SET projection_policy='old' WHERE id=?",(lot,))
    third=import_block(ws,tmp_path,'Block')
    assert third['counts']['refreshed']==1
    assert ws.page(lot,doc['pages'][0]['page_ref'])['ready']==result['ready']


def test_public_ai_switch_disables_both_source_contracts_without_touching_manual(tmp_path):
    import csv
    from core.integration.service import snapshot, submit
    from core.integration.validation import FIELDS
    from core.workspace.profile_settings import profile_from_query
    from test_semantic_pipeline import DAY

    root=tmp_path/'lot'
    setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    view,=snapshot(root)['pages']
    target=next(k for k,v in view['targets'].items() if v['kind']=='event')
    proposal=tmp_path/'proposal.csv'
    with proposal.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,FIELDS)
        writer.writeheader()
        writer.writerow(dict(page_ref=REF,revision=view['revision'],target=target,date=DAY,time='14:00',direction='U'))
    assert submit(root,proposal,ingest=True)['persisted']==1
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    ws.edit_event('lot',REF,'CREATE',{'date':DAY,'time':'06:00','direction':'E'},reason='Verified manual event')
    original_sources=ws.sources('lot')

    def times(result):
        return {e['value']['event_time_hhmm'] for e in result['page']['entities']
                if e['type']=='event' and not e.get('excluded')}

    assert {s['kind'] for s in original_sources if s['origin']=='ai'}=={'ai','history'}
    assert times(ws.page('lot',REF,profile_from_query({})))=={'06:00','07:30','14:00','18:00'}
    assert times(ws.page('lot',REF,profile_from_query({'ai':'0'})))=={'06:00','07:30'}
    assert times(ws.page('lot',REF,profile_from_query({'historical_ai':'0'})))=={'06:00','07:30'}
    assert times(ws.page('lot',REF,profile_from_query({'manual':'0'})))=={'07:30','14:00','18:00'}
    assert ws.sources('lot')==original_sources


def test_saved_profiles_expose_one_ai_setting(tmp_path):
    import json
    from core.workspace.profile_settings import profile_from_query
    root=tmp_path/'lot'
    setup(root)
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    assert profile_from_query({})==Profile()
    with ws.transaction(write=True) as db:
        db.execute('INSERT INTO profiles VALUES(?,?,?)',('lot','Old mixed',json.dumps({
            'ai':True,'historical_ai':False,'manual':True,'adjacent_recovery':False,
            'period_recovery':True,'disabled_sources':[]})))
    assert ws.profiles('lot')['Old mixed']==dict(ai=False,manual=True,
        adjacent_recovery=False,period_recovery=True)
    saved=ws.save_profile('lot','Unified',{'ai':False})
    assert saved['profile']==dict(ai=False,manual=True,adjacent_recovery=True,period_recovery=True)
    assert ws.profiles('lot')['Unified']==saved['profile']
    with ws.transaction() as db:
        stored=json.loads(db.execute("SELECT payload FROM profiles WHERE name='Unified'").fetchone()[0])
        assert 'historical_ai' not in stored


def test_recovery_strategy_metadata_and_filter(tmp_path):
    from core.workspace.explorer import WorkspaceIndex
    root=tmp_path/'lot'
    publish(root,has_period=False)
    publish_parsed(root)
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    def rows():
        import json
        with ws.transaction() as db:
            return [json.loads(r[0]) for r in db.execute(
                "SELECT payload FROM explorer_projection WHERE lot='lot' AND stage='effective'")]
    assert WorkspaceIndex(rows(),'test').query({'strategy':'any'})['total']==0
    applied=ws.set_period('lot',REF,'2020-11')
    row,=rows()
    assert row['strategy_counts']=={'period_recovery':1}
    assert WorkspaceIndex(rows(),'test').query({'strategy':'period_recovery'})['total']==1
    assert WorkspaceIndex(rows(),'test').query({'strategy':'adjacent'})['total']==0
    ws.set_active('lot',applied['source_id'],False)
    assert WorkspaceIndex(rows(),'test').query({'strategy':'any'})['total']==0


def test_strategy_attribution_uses_materialized_ready_evidence():
    from core.workspace.strategy_projection import event_strategies
    e=dict(type='event',value=dict(event_ts='2020-11-12 14:00:00',
          event_kind='U',event_time_hhmm='14:00',pairing_status='READY'),
          ai_evidence={'date_method':'adjacent_movements'})
    assert event_strategies(e)==['adjacent']
    assert event_strategies(dict(e,excluded=True))==[]
    assert event_strategies(dict(e,attribute_provenance={'date':{
        'origin':'manual_integration','revision_id':'human'}}))==[]
    ordinary=dict(e,ai_evidence={'date_method':'explicit_date'},
        ai_confirmations=[{'date_method':'adjacent_movements'}])
    assert event_strategies(ordinary)==[]
    assert event_strategies(dict(ordinary,derived_from_period='p',
        attribute_provenance={'date':{'method':'manual_period_and_day'}}))==['period_recovery']


def test_manual_empty_classification_reconciles_every_operational_view(tmp_path):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    from core.semantic.gap_summary import summarize
    from core.workspace.explorer import overview
    root=tmp_path/'Block'/'lot'
    original,_=setup(root)
    lot='Block/lot'
    ref=original['pages'][0]['page_ref']
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.import_lot(lot,root)
    ws.set_review(lot,ref,True)
    before=ws.page(lot,ref)
    assert before['coverage']['not_recovered']>0
    assert overview(ws,lot,root)['counts']['recovery_pages']==1
    assert ws.pages(lot,open_only=True)['total']==1
    ai=next(s for s in before['sources'] if s['kind']=='ai')
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        response=client.post('/api/workspace/page-state',json={
            'lot':lot,'ref':ref,'state':'EMPTY_VALID','revision':before['revision']})
        assert response.status_code==201,response.text
        result=response.json()
        assert result['manual_classification']['status']=='active'
        assert len(result['manual_classification']['dismissed_ai'])==before['coverage']['not_recovered']
        assert result['ready']==0
        query={'lot':lot,'stage':'effective','view':'to-review','source':'review','min':1}
        assert client.get('/api/explorer',params=query).json()['total']==0
        detail=client.get('/api/explorer',params={'lot':lot,'stage':'effective','doc':'card.json','page':1}).json()
        assert detail['row']['state']=='CLOSED_WITH_LIMITATIONS'
        assert detail['manual_classification']['state']=='EMPTY_VALID'
        assert detail['delivery_selection']['unrecovered']==[]
        assert detail['delivery_selection']['page_issues']=={}
        assert detail['manual_classification']['status']=='active'
    assert overview(ws,lot,root)['counts']['recovery_pages']==0
    assert ws.pages(lot,open_only=True)['total']==0
    assert ws.pages(lot)['summary']['ai_missing']==0
    composed=ws.compose(lot)
    assert summarize(composed['documents'])['delivery']['pages']==0
    assert summarize(composed['documents'])['delivery']['gaps']==0
    assert composed['report']['ready_events']==0
    assert ws.page(lot,ref)['parsed']==before['parsed']
    assert next(s for s in ws.sources(lot) if s['id']==ai['id'])==ai
    assert sum(s['kind']=='review' for s in ws.sources(lot))==1
    assert ws.page(lot,ref,Profile(manual=False))['page']['quality'].get('manual_classification') is None
    assert ws.set_page_state(lot,ref,'AUTO')['page']['quality'].get('manual_classification') is None
    assert overview(ws,lot,root)['counts']['recovery_pages']==1


def test_manual_classification_conflict_and_reopening(tmp_path):
    import json
    from core.workspace.explorer import overview
    from core.semantic.gap_summary import summarize
    root=tmp_path/'lot'
    original,_=setup(root)
    ref=original['pages'][0]['page_ref']
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    ws.set_page_state('lot',ref,'NON_ATTENDANCE')
    before=ws.sources('lot')
    with pytest.raises(ValueError,match='no_ready_events'):
        ws.set_page_state('lot',ref,'COMPLETE')
    assert ws.sources('lot')==before
    payload=json.loads((root/INPUT).read_text())
    payload['source']['run_id']='new-evidence'
    payload['pages'][0]['observations'][0]['time']='09:00'
    ident,=ws.import_ai('lot',payload)['sources']
    ws.set_active('lot',ident,True,replace=True)
    reopened=ws.page('lot',ref)
    assert reopened['page']['quality']['manual_classification']['status']=='stale'
    assert overview(ws,'lot',root)['counts']['recovery_pages']==1
    assert ws.set_page_state('lot',ref,'EMPTY_VALID')['page']['quality']['manual_classification']['status']=='active'
    assert overview(ws,'lot',root)['counts']['recovery_pages']==0
    ws.set_page_state('lot',ref,'PARTIAL')
    assert overview(ws,'lot',root)['counts']['recovery_pages']==1
    assert summarize(ws.compose('lot')['documents'])['delivery']['pages']==1


def test_complete_acknowledgement_keeps_ready_events_and_never_implicitly_excludes_them(tmp_path):
    from core.workspace.explorer import overview
    from core.semantic.gap_summary import summarize
    root=tmp_path/'lot'
    original,_=setup(root,has_period=True)
    ref=original['pages'][0]['page_ref']
    ws=workspace(tmp_path)
    ws.import_lot('lot',root)
    before=ws.page('lot',ref)
    assert before['ready']>0
    with pytest.raises(ValueError,match='ready_events_present'):
        ws.set_page_state('lot',ref,'EMPTY_VALID')
    after=ws.set_page_state('lot',ref,'COMPLETE')
    assert after['ready']==before['ready']
    assert after['page']['quality']['effective_state']=='CLOSED_WITH_LIMITATIONS'
    assert after['page']['quality']['manual_classification']['state']=='COMPLETE'
    assert overview(ws,'lot',root)['counts']['recovery_pages']==0
    # Technical failures are outside the operator's classification.
    doc=ws.compose('lot')['documents']
    fid=doc[0]['pages'][0]['page_record']['source_file_id']
    assert summarize(doc,{fid:{'pages':[1],'employee':'Test'}})['delivery']['pages']==1
    ws.set_page_state('lot',ref,'UNRECOGNIZED')
    assert overview(ws,'lot',root)['counts']['recovery_pages']==1
    assert ws.page('lot',ref)['ready']==before['ready']
