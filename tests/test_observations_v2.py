import csv
import json
from copy import deepcopy

import pytest

from core.integration.service import submit, snapshot
from core.integration.observation_adapters import adapt_page, text_page
from core.integration.entity_revisions import submit_entity_revision
from core.pipeline.fingerprints import fingerprint
from core.semantic.merge import history_revision, merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import read_documents, generation
from test_semantic_pipeline import publish, REF


def context(root):
    page=next(read_documents(root,'parsed'))['pages'][0]
    view=page['integration_context']
    return dict(page_ref=REF,revision=view['revision'],source_digest=view['page']['source_digest'])


def load_observations(root, rows, model='vlm', status='ok'):
    payload={'schema':'nursind.observations.v2','source':{'type':'ai','model':model},
             'pages':[{**context(root),'status':status,'observations':rows}]}
    path=root/'readings.json';path.write_text(json.dumps(payload))
    return submit(root,path,ingest=True)


def effective(root):
    merge_integrations(root)
    return next(read_documents(root,'effective'))['pages'][0]


def revise(root, action, changes=None, target=None, observations=(), **extra):
    request={**context(root),'expected_history':history_revision(root),'action':action,
             'reason':'Verified on source','observation_ids':list(observations), **extra}
    if changes is not None: request['changes']=changes
    if target: request.update(target_id=target['id'],expected_entity=fingerprint(target))
    return submit_entity_revision(root,request)


def test_sparse_observations_none_and_discordant_agents_never_change_events(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    rows=[{'type':'event','time':'14:35'}, {'type':'event','time':'14:35'},
          {'type':'event','time':'07:30','direction':None,'day':12}]
    assert load_observations(tmp_path,rows)['persisted']==4  # page receipt + 3 occurrences
    assert load_observations(tmp_path,rows)['persisted']==0
    assert load_observations(tmp_path,[{'type':'event','time':'14:40'}],model='other')['persisted']==2
    page=effective(tmp_path)
    assert len(page['observations'])==4
    assert len(page['agent_reviews'])==2
    assert {i['reconciliation']['state'] for i in page['observations']}=={'UNRESOLVED','MATCHED'}
    before=(generation(tmp_path,'parsed')/'events.csv').read_bytes()
    assert (generation(tmp_path,'effective')/'events.csv').read_bytes()==before
    assert text_page('NONE')=={'status':'ok','observations':[]}
    assert text_page('')['status']=='error'
    assert text_page('0730 E - - -\n1435 U 12 420')['status']=='partial'
    assert text_page('NONE',status='truncated')['status']=='truncated'
    assert load_observations(tmp_path,[],status='ok')['persisted']==1
    assert effective(tmp_path)['entities']==next(read_documents(tmp_path,'parsed'))['pages'][0]['entities']


def test_text_adapter_notebook_and_coordinates(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    converted=adapt_page('0730 E 12 135 420\n1435 U - - -',context(tmp_path),{'type':'ai'})
    rows=converted['pages'][0]['observations']
    assert rows[0]['point']==[.135,.42] and rows[1]['day'] is None
    notebook={'status':'ok','events':[{'time':'0730','direction':'?','day_observed':None,
              'point_pdf_norm':[.135,.42],'bbox_pdf_norm':[.1,.4,.2,.45], 'ocr_refined':[.14,.42]}]}
    converted=adapt_page(notebook,context(tmp_path),{'type':'ai'},format='notebook')
    assert converted['pages'][0]['observations'][0]['direction'] is None
    assert converted['pages'][0]['metadata']['original_events']==notebook['events']
    path=tmp_path/'notebook.json';path.write_text(json.dumps(converted))
    assert submit(tmp_path,path,ingest=True)['persisted']==2


def test_partial_strict_and_impossible_values(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    rows=[{'type':'event','time':'14:35'}, {'type':'event','time':'25:00'},
          {'type':'event','time':'14:35','point':[.9,.9],'bbox':[.1,.1,.2,.2]}]
    payload={'schema':'nursind.observations.v2','source':{'type':'ai'},
             'pages':[{**context(tmp_path),'status':'ok','observations':rows}]}
    path=tmp_path/'readings.json';path.write_text(json.dumps(payload))
    assert submit(tmp_path,path,ingest=True,strict=True)['blocked']
    assert not (tmp_path/'integration/history.json').exists()
    result=submit(tmp_path,path,ingest=True)
    assert result['counts']=={'ACCEPTED':2,'INVALID':2}
    bad=deepcopy(payload);bad['pages'][0]['source_digest']='wrong';path.write_text(json.dumps(bad))
    assert submit(tmp_path,path,ingest=True)['persisted']==0
    assert submit(tmp_path,path,ingest=True,authorized=set())['persisted']==0


def test_manual_resolve_update_delete_revoke_preserves_parser_and_attribute_origin(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    original=next(read_documents(tmp_path,'parsed'))
    load_observations(tmp_path,[{'type':'event','time':'14:35'}])
    page=effective(tmp_path); observed=page['observations'][0]
    created=revise(tmp_path,'CREATE',{'time':'14:35'},observations=[observed['observation_id']])
    page=effective(tmp_path)
    new=next(e for e in page['entities'] if e.get('revision_ids'))
    assert new['value']['event_ts'] is None and new['value']['event_kind'] is None
    assert len(list(csv.DictReader((generation(tmp_path,'effective')/'events.csv').open())))==1
    changed=revise(tmp_path,'UPDATE',{'date':'2020-11-12','direction':'U'},new)
    page=effective(tmp_path);new=next(e for e in page['entities'] if e['id']==new['id'])
    assert new['attribute_provenance']['time']['revision_id']==created['revision_id']
    assert new['attribute_provenance']['date']['revision_id']==changed['revision_id']
    assert len(list(csv.DictReader((generation(tmp_path,'effective')/'events.csv').open())))==2
    deleted=revise(tmp_path,'DELETE',target=new)
    assert next(e for e in effective(tmp_path)['entities'] if e['id']==new['id'])['excluded']
    assert len(list(csv.DictReader((generation(tmp_path,'effective')/'events.csv').open())))==1
    revise(tmp_path,'REVOKE',revokes=deleted['revision_id'])
    assert not next(e for e in effective(tmp_path)['entities'] if e['id']==new['id']).get('excluded')
    assert next(read_documents(tmp_path,'parsed'))==original


def test_unique_position_different_and_duplicate_claim_ambiguity(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    load_observations(tmp_path,[{'type':'event','time':'07:35','direction':'E','point':[.3,.112]}])
    page=effective(tmp_path);item=page['observations'][0]
    assert item['reconciliation']['state']=='DIFFERENT'
    target=next(e for e in page['entities'] if e['id']==item['reconciliation']['candidate_ids'][0])
    revised=revise(tmp_path,'UPDATE',{'time':'07:35'},target,observations=[item['observation_id']])
    new=next(e for e in effective(tmp_path)['entities'] if e['id']==target['id'])
    assert new['value']['event_time_hhmm']=='07:35'
    assert new['attribute_provenance']['direction']['origin']=='parser'
    assert new['attribute_provenance']['time']['revision_id']==revised['revision_id']
    load_observations(tmp_path,[{'type':'event','time':'07:35','point':[.3,.112]},
                               {'type':'event','time':'07:36','point':[.3,.112]}])
    states=[i['reconciliation']['state'] for i in effective(tmp_path)['observations']]
    assert states[-2:]==['AMBIGUOUS','AMBIGUOUS']


def test_v2_documentary_observations_accept_complete_pages_without_reopening(tmp_path):
    publish(tmp_path,resolved=True);publish_parsed(tmp_path)
    assert not snapshot(tmp_path)['pages']
    assert load_observations(tmp_path,[{'type':'event','time':'07:30','direction':'E','day':12}])['persisted']==2
    page=effective(tmp_path)
    assert page['observations'][0]['reconciliation']['state']=='MATCHED'
    assert page['quality']['effective_state']=='COMPLETE'


def test_ai_approval_precedence_and_compare_and_swap(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    load_observations(tmp_path,[{'type':'event','time':'07:35','direction':'E','point':[.3,.112]}])
    page=effective(tmp_path);o=page['observations'][0]
    proposal=page['revision_proposals'][0]
    request={**context(tmp_path),'expected_history':history_revision(tmp_path),'reason':'Approved observation',
             **{k:v for k,v in proposal.items() if k not in {'proposal_id','status'}}}
    accepted=submit_entity_revision(tmp_path,request,origin='ai_integration')
    assert submit_entity_revision(tmp_path,request,origin='ai_integration')['duplicate']
    target=next(e for e in effective(tmp_path)['entities'] if e['id']==proposal['target_id'])
    assert target['attribute_provenance']['time']['origin']=='ai_integration'
    assert o['observation_id'] in target['attribute_provenance']['time']['observation_ids']
    manual=revise(tmp_path,'UPDATE',{'time':'07:40'},target)
    load_observations(tmp_path,[{'type':'event','time':'07:45','point':[.3,.112]}],model='other')
    page=effective(tmp_path);target=next(e for e in page['entities'] if e['id']==target['id'])
    observed=next(i for i in page['observations'] if i['source']['model']=='other')
    blocked={**context(tmp_path),'expected_history':history_revision(tmp_path),'action':'UPDATE','changes':{'time':'07:45'},
             'target_id':target['id'],'expected_entity':fingerprint(target),'observation_ids':[observed['observation_id']],
             'reason':'Lower authority proposal'}
    before=(tmp_path/'integration/history.json').read_bytes()
    with pytest.raises(ValueError,match='AUTHORITY_CONFLICT'):
        submit_entity_revision(tmp_path,blocked,origin='ai_integration')
    assert (tmp_path/'integration/history.json').read_bytes()==before
    stale={**blocked,'expected_history':'stale'}
    with pytest.raises(ValueError,match='Storico cambiato'):submit_entity_revision(tmp_path,stale)
    revise(tmp_path,'REVOKE',revokes=manual['revision_id'])
    page=effective(tmp_path);target=next(e for e in page['entities'] if e['id']==target['id'])
    assert target['value']['event_time_hhmm']=='07:35'
    assert next(i for i in page['entity_revisions'] if i['revision_id']==accepted['revision_id'])['status']=='active'


def test_legacy_addition_cannot_displace_accepted_manual_revision(tmp_path):
    from test_distributed_review import write_csv
    publish(tmp_path);publish_parsed(tmp_path)
    target=next(e for e in effective(tmp_path)['entities'] if e['type']=='event')
    revise(tmp_path,'UPDATE',{'time':'07:35'},target)
    view=snapshot(tmp_path)['pages'][0]
    row_ref=next(iter(view['row_refs']))
    path=tmp_path/'legacy.csv'
    write_csv(path,[{'page_ref':REF,'revision':view['revision'],'target':f'new-event:{row_ref}:1',
                    'date':'2020-11-12','time':'07:35','direction':'E','word_indices':'[20]'}])
    report=submit(tmp_path,path,ingest=True)
    assert report['counts']=={'CONFLICT':1} and report['persisted']==0
    assert next(e for e in effective(tmp_path)['entities'] if e['id']==target['id'])['value']['event_time_hhmm']=='07:35'


def test_minimal_agent_bundle_and_collect_v2(tmp_path):
    from zipfile import ZipFile
    from core.integration.distributed import generate,collect
    from test_distributed_review import setup_lot
    root,_=setup_lot(tmp_path,'LOT')
    package,=generate(tmp_path,lot='LOT',observations=True)['batches']
    with ZipFile(package['zip']) as archive:
        names=archive.namelist()
        assert not any(n.startswith('context/') or n.endswith('.csv') for n in names)
        manifest=json.loads(archive.read('manifest.json'))
        assert list(manifest)==['pages'] and list(manifest['pages'][0])==['pdf','output']
    from pathlib import Path
    folder=Path(package['zip']).parent
    outer=json.loads((folder/'manifest.json').read_text())
    bound=outer['pages'][0]
    response=adapt_page('0730 E - - -',bound,{'type':'ai','model':'vlm'})
    (folder/package['response']).write_text(json.dumps(response))
    result=collect(tmp_path,lot='LOT')
    assert result['persisted']==2 and result['rejected']==0 and not result['errors']
    assert collect(tmp_path,lot='LOT')['skipped']==1
    attempt=Path(result['results'][0]['report_dir'])
    accepted=json.loads((attempt/'accepted.json').read_text())
    assert accepted['schema']=='nursind.observations.v2'
    assert accepted['pages'][0]['observations'][0]['time']=='07:30'


@pytest.mark.parametrize('bad',[{'type':'event','time':'99:00'}, {'type':'event','time':'07:30','day':32},
                              {'type':'event','time':'07:30','direction':'?'}, {'type':'page'}])
def test_invalid_observation_cannot_impersonate_page_receipt(tmp_path,bad):
    publish(tmp_path);publish_parsed(tmp_path)
    result=load_observations(tmp_path,[bad])
    assert result['counts']=={'ACCEPTED':1,'INVALID':1}
    assert not effective(tmp_path)['observations']


def test_supporting_document_observations_and_inference_statuses(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    rows=[{'type':'period','value':'2021-03'},{'type':'date','value':'2021-03-12'},
          {'type':'daily_row','day':12,'bbox':[.05,.41,.92,.44]}]
    assert load_observations(tmp_path,rows)['persisted']==4
    assert load_observations(tmp_path,[],status='error')['persisted']==1
    assert load_observations(tmp_path,[],status='truncated')['persisted']==1
    page=effective(tmp_path)
    assert len(page['observations'])==3
    assert {r['agent_status'] for r in page['agent_reviews']}=={'ok','error','truncated'}
    assert page['quality']['effective_state']=='PARTIAL'
    assert not page['revision_proposals']


def test_stale_pdf_reading_is_retained_and_conversion_does_not_rebind_notebook(tmp_path):
    from core.integration.observation_adapters import adapt_notebook
    publish(tmp_path);publish_parsed(tmp_path)
    bound=context(tmp_path)
    notebook=[{'page_ref':REF,'revision':bound['revision'],'status':'ok','observations':[
        {'time':'07:30','direction':'E','day_observed':12,'point_pdf_norm':[.3,.112],
         'raw_point_pdf_norm':None,'localized_point_pdf_norm':[.3,.112],'ocr_word_indices':[20]}]}]
    converted=adapt_notebook(notebook,[bound],{'type':'ai'})
    assert converted['pages'][0]['observations'][0]['point'] is None
    wrong={**bound,'source_digest':'not-the-same-pdf'}
    notebook[0]['source_digest']=bound['source_digest']
    with pytest.raises(ValueError,match='discordante'):adapt_notebook(notebook,[wrong],{'type':'ai'})
    converted['pages'][0]['revision']='old-context'
    path=tmp_path/'old.json';path.write_text(json.dumps(converted))
    assert submit(tmp_path,path,ingest=True)['persisted']==2
    item=effective(tmp_path)['observations'][0]
    assert item['status']=='pending' and item['reconciliation']['state']=='STALE'
    assert item['reported_refinement']['ocr_word_indices']==[20]


@pytest.mark.parametrize('direction', ['E', 'U'])
def test_cross_page_revision_collision_respects_direction(tmp_path, direction):
    publish(tmp_path,page_count=2);publish_parsed(tmp_path)
    pages=next(read_documents(tmp_path,'parsed'))['pages']
    target=next(e for e in pages[0]['entities'] if e['type']=='event')
    revise(tmp_path,'UPDATE',{'time':'07:40'},target)
    before=history_revision(tmp_path)
    view=pages[1]['integration_context']
    request=dict(page_ref=pages[1]['page_ref'],revision=view['revision'],source_digest=view['page']['source_digest'],
        expected_history=before,action='CREATE',changes={'time':'07:40','direction':direction,'date':'2020-11-12'},
        reason='Explicit cross-page duplicate check')
    if direction == 'E':
        with pytest.raises(ValueError,match='GLOBAL_TIME_CONFLICT'):
            submit_entity_revision(tmp_path,request)
        assert history_revision(tmp_path)==before
    else:
        submit_entity_revision(tmp_path,request)
        merge_integrations(tmp_path)
        events = [e['value']['event_kind'] for d in read_documents(tmp_path,'effective')
                  for p in d['pages'] for e in p['entities']
                  if e['type']=='event' and e['value'].get('event_ts')=='2020-11-12 07:40:00']
        assert sorted(events)==['E','U']
    assert target in next(read_documents(tmp_path,'parsed'))['pages'][0]['entities']


def test_http_operator_resolution_and_revocation(tmp_path,monkeypatch,caplog):
    import logging,threading,urllib.request
    from urllib.error import HTTPError
    from urllib.parse import urlencode
    from http.server import ThreadingHTTPServer
    from test_inspector_refresh import server
    from test_distributed_review import setup_lot
    root,_=setup_lot(tmp_path,'LOT')
    caplog.set_level(logging.INFO)
    load_observations(root,[{'type':'event','time':'14:35'}]);effective(root)
    original=next(read_documents(root,'parsed'))
    pointer=(root/'effective/run_manifest.json').read_bytes()
    merges=[]
    merge=server.merge_integrations
    def explicit_merge(base):
        merges.append(base)
        return merge(base)
    monkeypatch.setattr(server,'merge_integrations',explicit_merge)
    catalog=server.Catalog(tmp_path)
    lot=next(iter(catalog.lots))
    annotation_type=server.AnnotationStore
    monkeypatch.setattr(server,'AnnotationStore',lambda _:annotation_type(tmp_path/'annotations.json'))
    with ThreadingHTTPServer(('127.0.0.1',0),server.make_handler(catalog)) as httpd:
        worker=threading.Thread(target=httpd.serve_forever,daemon=True);worker.start()
        base=f'http://127.0.0.1:{httpd.server_port}'
        def page():
            with urllib.request.urlopen(base+'/api/page?'+urlencode({'lot':lot,'doc':'card.json','page':1})) as r:
                return json.load(r)
        def post(request,route='/api/entity-revisions'):
            payload={'lot':lot,'request':request} if route=='/api/entity-revisions' else {'lot':lot,**request}
            data=json.dumps(payload).encode()
            with urllib.request.urlopen(urllib.request.Request(base+route,data=data,
                    headers={'Content-Type':'application/json'})) as r:return r.status,json.load(r)
        try:
            data=page();semantic=data['semantic'];observed=semantic['effective']['observations'][0]
            request=dict(page_ref=REF,revision=semantic['review_revision'],source_digest=semantic['review_source_digest'],
                expected_history=semantic['history_revision'],action='CREATE',changes={'time':'14:35'},
                observation_ids=[observed['observation_id']],reason='Verified synthetic HTTP test')
            code,created=post(request)
            assert code==201 and not created['published'] and created['merge_required']
            data=page();items=data['semantic']['preview']['items']
            assert data['semantic']['preview']['published'] is False
            unresolved=next(i for i in items if i['kind']=='semantic_event' and i['detail'].get('revision_ids'))
            assert unresolved['pairing_status']=='UNRESOLVED_EXTRACTION'
            assert unresolved['detail']['attribute_provenance']['direction']['origin']=='unknown'
            request.update(expected_history=data['semantic']['history_revision'],action='REVOKE',revokes=created['revision_id'])
            request.pop('changes');request.pop('observation_ids')
            assert not post(request)[1]['published']
            assert not any(i['detail'].get('revision_ids') for i in page()['semantic']['preview']['items'] if i['kind']=='semantic_event')
            for value in ('COMPLETE','AMBIGUOUS'):
                semantic=page()['semantic']
                state=dict(document_id='docs/card.json',page_ref=REF,expected_revision=semantic['review_revision'],
                    expected_history=semantic['history_revision'],value=value,reason='Synthetic batch decision')
                assert not post(state,'/api/page-revisions')[1]['published']
                semantic=page()['semantic']
                assert semantic['effective'] is None
                assert semantic['preview']['quality']['effective_state']==value
            assert not merges
            assert (root/'effective/run_manifest.json').read_bytes()==pointer
            def unavailable(_):
                raise RuntimeError('Synthetic writer busy')
            monkeypatch.setattr(server,'merge_integrations',unavailable)
            saved_history=history_revision(root)
            with pytest.raises(HTTPError) as failed:
                post({},'/api/merge')
            assert failed.value.code==503 and history_revision(root)==saved_history
            assert (root/'effective/run_manifest.json').read_bytes()==pointer
            monkeypatch.setattr(server,'merge_integrations',explicit_merge)
            assert post({},'/api/merge')[1]['published']
            assert merges==[root]
            assert 'Inspector | applicazione modifiche' in caplog.text and 'pubblicata=1' in caplog.text
            assert page()['semantic']['effective']['quality']['effective_state']=='AMBIGUOUS'
            assert next(read_documents(root,'parsed'))==original
        finally:
            httpd.shutdown();worker.join(timeout=5)


def test_period_day_derivation_and_nullable_idempotence(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    row={'type':'event','time':'14:35','direction':'U','day':13}
    assert load_observations(tmp_path,[row])['persisted']==2
    page=effective(tmp_path);proposal=page['revision_proposals'][0]
    assert proposal['changes']['date']=='2020-11-13'
    request={**context(tmp_path),'expected_history':history_revision(tmp_path),'reason':'Approved derived date',
             **{k:v for k,v in proposal.items() if k not in {'proposal_id','status'}}}
    submit_entity_revision(tmp_path,request,origin='ai_integration')
    new=next(e for e in effective(tmp_path)['entities'] if e.get('revision_ids'))
    assert new['value']['event_ts']=='2020-11-13 14:35:00'
    assert new['attribute_provenance']['date']['attribute_source']['method']=='period_and_observed_day'
    # Omission and explicit null denote the same reading, not another event.
    raw={'type':'event','time':'08:15'}
    assert load_observations(tmp_path,[raw],model='null-test')['persisted']==2
    assert load_observations(tmp_path,[{**raw,'direction':None,'day':None,'date':None,'point':None,'bbox':None}],model='null-test')['persisted']==0
    assert text_page('0730 E')['observations'][0]['time']=='07:30'
    partial=text_page('0730 E 12 - 420')
    assert partial['status']=='partial' and partial['observations'][0]['point'] is None


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_operator_cli_conversion_revision_and_default_package(tmp_path,mode):
    import subprocess,sys
    from pathlib import Path
    from zipfile import ZipFile
    from test_distributed_review import setup_lot
    root,_=setup_lot(tmp_path,'LOT')
    cli=Path(__file__).resolve().parents[1]/'src/scripts/review.py'
    def run(action,*args):
        result=subprocess.run([sys.executable,str(cli),action,'--run',str(tmp_path),'--lot','LOT',
                               *mode,*map(str,args)],capture_output=True,text=True)
        assert result.returncode==0,(result.stdout,result.stderr)
        assert 'INFO' in result.stderr
        if '--json' in mode:return json.loads(result.stdout)
        assert len(result.stdout.splitlines())<=2
        return result.stdout
    bound=context(root)
    manifest=tmp_path/'context.json';manifest.write_text(json.dumps(bound))
    text=tmp_path/'output.txt';text.write_text('0730 ? - - -')
    converted=tmp_path/'observations.json'
    run('adapt',text,'--context',manifest,'--out',converted)
    assert json.loads(converted.read_text())['pages'][0]['observations'][0]['direction'] is None
    request=tmp_path/'revision.json'
    request.write_text(json.dumps({**bound,'expected_history':history_revision(root),'action':'CREATE',
                                 'changes':{'time':'14:35'},'reason':'Synthetic CLI verification'}))
    run('revise',request)
    assert not (root/'effective/run_manifest.json').exists()
    merge_integrations(root)
    assert any(e.get('revision_ids') for e in next(read_documents(root,'effective'))['pages'][0]['entities'])
    run('generate')
    package=next((root.parent/'review/batches').rglob('*.zip'))
    with ZipFile(package) as archive:
        assert list(json.loads(archive.read('manifest.json')))==['pages']
        assert not any(n.endswith('.csv') for n in archive.namelist())


@pytest.mark.parametrize('bad',[12,True,{},'events'])
def test_malformed_page_observations_are_rejected_without_crash(tmp_path,bad):
    publish(tmp_path);publish_parsed(tmp_path)
    payload={'schema':'nursind.observations.v2','source':{'type':'ai'},
             'pages':[{**context(tmp_path),'status':'ok','observations':bad}]}
    path=tmp_path/'bad.json';path.write_text(json.dumps(payload))
    assert submit(tmp_path,path,ingest=True)['counts']=={'INVALID':1}
    assert not effective(tmp_path).get('observations')


def test_notebook_invalid_rows_preserve_correct_refinement_provenance(tmp_path):
    publish(tmp_path);publish_parsed(tmp_path)
    raw={'status':'ok','observations':[{'time':'bad','ocr_word_indices':[999]},
        {'time':'07:30','ocr_word_indices':[20]}]}
    result=adapt_page(raw,context(tmp_path),{'type':'ai'},format='notebook')
    assert result['pages'][0]['status']=='partial'
    assert len(result['pages'][0]['metadata']['adapter_errors'])==1
    path=tmp_path/'converted.json';path.write_text(json.dumps(result))
    assert submit(tmp_path,path,ingest=True)['persisted']==2
    observed=effective(tmp_path)['observations'][0]
    assert observed['reported_refinement']['ocr_word_indices']==[20]
    result['pages'][0]['page_ref']=[]
    path.write_text(json.dumps(result))
    assert submit(tmp_path,path,ingest=True)['counts']=={'INVALID':2}
