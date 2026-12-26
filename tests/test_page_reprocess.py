import json
from types import SimpleNamespace
from time import sleep, monotonic

import pymupdf
import pytest
from core.documents.ocr_options import OcrOptions
from core.events.extraction.versioning import new_run, parser_config
from core.semantic.direct_parse import parse_one
from core.workspace import page_reprocess as jobs


def make_layout(number, punch='E08:00'):
    layout={'page_no':number,'width':595,'height':842,'words':[], 'lines':[], 'rotation_ccw':0}
    for n, items in enumerate([[(10,'Giugno'),(50,'2024')],[(10,'17'),(28,'Lu'),(70,punch),(110,'U15:12')]]):
        indices=[]
        for x,t in items:
            i=len(layout['words']);indices.append(i)
            layout['words'].append(dict(word_index=i,text=t,x0=x,x1=x+10,y0=n*16,y1=n*16+12,confidence=99))
        layout['lines'].append(dict(line_id=f'p{number}_l{n}',text=' '.join(t for _,t in items),word_indices=indices))
    return layout


def fixture(tmp_path):
    root=tmp_path/'artifacts';path=root/'documents/docs/card.json';path.parent.mkdir(parents=True)
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as p:
        p.new_page(width=595,height=842);p.new_page(width=595,height=842);p.save(pdf)
    source=jobs.file_digest(pdf)
    payload={'schema_version':1,'source':{'file_name':'card.pdf','file_id':'card'},
        'document':{'full_text':'Giugno 2024\n17 Lu E08:00 U15:12','page_count':2},
        'extraction':{'has_text_layer':True,'source_sha256':source,'pages':[{'method':'ocr','page_no':i} for i in [1,2]]},
        'layout':{'pages':[make_layout(1),make_layout(2)]}}
    path.write_text(json.dumps(payload))
    row={'employee':'Test','file_id':'card','file_name':'card.pdf','doc_json':'docs/card.json'}
    run=new_run(parser_config(5)); run['status']='complete'
    baseline,_=parse_one(root,row,run,0)
    return root,path,pdf,payload,row,baseline,source


def test_frozen_single_page_candidate_real_parser(tmp_path):
    root,path,pdf,payload,row,baseline,source=fixture(tmp_path)
    before=path.read_bytes()
    payload['layout']['pages'][1]=make_layout(2,'E08:12')
    run=new_run(parser_config(5));run['status']='complete'
    candidate=jobs.candidate_document(root,row,payload,baseline,run,2,tmp_path/'shadow-checkpoints')
    assert candidate['pages'][0]==baseline['pages'][0]
    assert any(e['value'].get('event_time_hhmm')=='08:12' for e in candidate['pages'][1]['entities'] if e['type']=='event')
    assert path.read_bytes()==before and jobs.file_digest(pdf)==source


def wait(manager,job):
    end=monotonic()+15
    while monotonic()<end:
        state=manager.get(job)
        if state['status'] in jobs.TERMINAL:
            return state
        sleep(.05)
    pytest.fail('job did not terminate')


def test_job_pipeline_real_parser_shadow_checkpoints_and_idempotent(tmp_path,monkeypatch):
    root,path,pdf,payload,row,baseline,source=fixture(tmp_path)
    ref=baseline['pages'][1]['page_ref']; raw=path.read_bytes()
    manifest={'document_hashes':{baseline['document_id']:jobs.fingerprint(baseline)},'generation':'fixture'}
    effective=jobs.compose([baseline],manifest,[],build_report=False)
    page=effective['documents'][0]['pages'][1]
    base=dict(doc=baseline,manifest=manifest,detail={'page':page,'parsed':baseline['pages'][1],'decisions':[]},sources=[],source_rows_digest='fixture')
    monkeypatch.setattr(jobs,'snapshot',lambda *args:base)
    monkeypatch.setattr(jobs,'resolve_document',lambda *args:{'source_sha256':source,'doc_json':'docs/card.json','document':path,'pdf':pdf,'file_id':'card'})
    monkeypatch.setattr(jobs,'load_lot_config',lambda p:SimpleNamespace(paths=SimpleNamespace(pipeline_root=root),step=lambda name:{}))
    from dataclasses import dataclass
    @dataclass(frozen=True)
    class Options:
        ocr: OcrOptions
    monkeypatch.setattr(jobs,'build_extract_documents_options',lambda *args:Options(OcrOptions()))
    monkeypatch.setattr(jobs,'extraction_signature',lambda x:'fixture')
    monkeypatch.setattr(jobs,'policy_identity',lambda:'fixture')
    monkeypatch.setattr(jobs,'load_approved',lambda *args:{})
    monkeypatch.setattr(jobs,'verify_inputs',lambda *args,**kwargs:[row])
    calls=[]
    from core.documents import ocr, offline_sources
    monkeypatch.setattr(offline_sources,'require_local_models',lambda:None)
    def recognize(page, options):
        calls.append(page.page_number)
        assert options.enabled and options.region_ocr
        return make_layout(page.page_number,'E08:12')
    monkeypatch.setattr(ocr,'recognize_page',recognize)
    manager=jobs.PageReprocessJobs(None,SimpleNamespace(lots={'lot':root}),tmp_path/'jobs')
    req=dict(lot='lot',doc='card.json',ref=ref,page=2,expected_revision=1)
    started=manager.start(req); terminal=wait(manager,started['job_id'])
    assert terminal['status']=='hold',terminal
    assert terminal['progress']==100 and terminal['publication']=='shadow'
    assert terminal['summary']['lost_ready'] + terminal['summary']['changed_ready'] >= 1
    assert terminal['summary']['before']['effective']['ready']==2
    assert terminal['summary']['after']['effective']['ready']==2
    assert terminal['proposal_ref']==started['job_id']
    assert calls==[2] and path.read_bytes()==raw and jobs.file_digest(pdf)==source
    assert manager.start(req)==terminal and calls==[2]
    proposal=jobs.load_json(str(tmp_path/'jobs'/started['job_id']/'proposal.json'))
    assert jobs.fingerprint(proposal['candidate']['pages'][0])==jobs.fingerprint(baseline['pages'][0])
    assert manager.cancel(started['job_id'])==terminal
    with pytest.raises(ValueError):
        manager.start(dict(req,page=True))
    with pytest.raises(ValueError):
        manager.get('../bad')


def test_previous_manual_correction_recomposes_and_sources_remain_exact(tmp_path):
    from core.workspace.store import Workspace
    from test_manual_period import setup
    root=tmp_path/'lot'
    original,_=setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    ref=original['pages'][0]['page_ref']
    ws=Workspace(tmp_path/'workspace.sqlite');ws.import_lot('lot',root)
    old=ws.page('lot',ref)
    target=next(e for e in old['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='18:00')
    updated=ws.edit_event('lot',ref,'UPDATE',{'time':'18:10'},target['id'],reason='PDF')
    sources=ws.sources('lot')
    base=jobs.snapshot(ws,'lot',ref,updated['revision'])
    result=jobs.compose([base['doc']],base['manifest'],base['sources'],build_report=False)
    page=result['documents'][0]['pages'][0]
    assert any(e['id']==target['id'] and e['value']['event_time_hhmm']=='18:10' for e in page['entities'])
    assert ws.sources('lot')==sources
    assert ws.page('lot',ref)==updated


def test_local_tesseract_one_page_then_real_parser(tmp_path):
    from core.documents.ocr import check_tesseract
    from time import perf_counter
    options=OcrOptions(enabled=True,engine='tesseract',language='eng',dpi=180,auto_orient=False,deskew=False,preprocess=False,region_ocr=True)
    try:
        check_tesseract(options)
    except RuntimeError:
        pytest.skip('Tesseract not installed')
    root,path,pdf,payload,row,baseline,_=fixture(tmp_path)
    with pymupdf.open() as p:
        for number in [1,2]:
            page=p.new_page(width=595,height=842)
            page.insert_text((30,50),'Giugno 2024',fontsize=20)
            page.insert_text((30,95),'17 Lu     E08:12    U15:12',fontsize=20)
        p.save(pdf)
    payload['extraction']['source_sha256']=jobs.file_digest(pdf)
    path.write_text(json.dumps(payload));raw=path.read_bytes()
    run=new_run(parser_config(5));run['status']='complete'
    baseline,_=parse_one(root,row,run,0)
    started=perf_counter(); record=jobs.force_page_ocr(pdf,2,options)
    payload['layout']['pages'][1]=record['layout']
    candidate=jobs.candidate_document(root,row,payload,baseline,run,2,tmp_path/'shadow-checkpoints')
    print(f'Local synthetic OCR + parser seconds: {perf_counter()-started:.3f}')
    assert candidate['pages'][0]==baseline['pages'][0]
    assert record['metadata']['page_no']==2 and record['metadata']['method']=='ocr'
    assert any(e['value'].get('event_time_hhmm')=='08:12' for e in candidate['pages'][1]['entities'] if e['type']=='event')
    assert path.read_bytes()==raw


def test_api_dispatch_and_capability(tmp_path, monkeypatch):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    from core.workspace.store import Workspace
    from test_manual_period import setup
    root=tmp_path/'Block'/'lot'
    original,_=setup(root,has_period=True)
    lot='Block/lot';ref=original['pages'][0]['page_ref']
    ws=Workspace(tmp_path/'.workspace.sqlite');ws.import_lot(lot,root)
    revision=ws.page(lot,ref)['revision']
    job='f'*64
    payload=dict(lot=lot,doc='card.json',ref=ref,page=1,expected_revision=revision)
    calls=[]
    def start(manager, request):
        calls.append(request)
        return {'job_id':job,'status':'running','phase':'queued','progress':0,'publication':'shadow'}
    monkeypatch.setattr(jobs.PageReprocessJobs,'start',start)
    monkeypatch.setattr(jobs.PageReprocessJobs,'get',lambda self, ident:{'job_id':ident,'status':'review_required','phase':'complete','progress':100,'publication':'shadow'})
    monkeypatch.setattr(jobs.PageReprocessJobs,'cancel',lambda self, ident:{'job_id':ident,'status':'running','cancel_requested':True})
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        route='/api/workspace/page-reprocess'
        started=client.post(route,json=payload)
        assert started.status_code==202 and started.json()['job_id']==job
        assert calls==[payload]
        assert client.get(route,params={'job_id':job}).json()['progress']==100
        assert client.post(route+'/cancel',json={'job_id':job}).json()['cancel_requested']
        assert client.post(route+'/cancel',json={'job_id':job,'extra':True}).status_code==400
        effective=client.get('/api/explorer',params={'lot':lot,'doc':'card.json','page':1,'stage':'effective'})
        assert effective.status_code==200,effective.text
        assert effective.json()['page_reprocess_supported'] is True
        parsed=client.get('/api/explorer',params={'lot':lot,'doc':'card.json','page':1,'stage':'parsed'})
        assert parsed.status_code==200 and parsed.json()['page_reprocess_supported'] is False


def test_exact_approved_recovery_rebound_before_parse_but_drift_holds(tmp_path):
    root,path,pdf,payload,row,baseline,source=fixture(tmp_path)
    layout=payload['layout']['pages'][1]
    word=next(w for w in layout['words'] if w['text']=='E08:00')
    edit={'identity':{'file_id':'card','source_digest':source,'document':'docs/card.json','page_no':2,'layout_digest':jobs.fingerprint(layout)},
          'word_index':word['word_index'],'bbox':[word[k] for k in ('x0','y0','x1','y1')], 'kind':'visual_change',
          'original':'E08:00','proposed':'E08:12','clock_confidence':96,'review_ref':'independent-pdf-review'}
    bound,applied,hold=jobs.rebind_verified_overlay(payload,[edit],2,'docs/card.json')
    assert applied==1 and not hold and word['text']=='E08:00'
    run=new_run(parser_config(5));run['status']='complete'
    candidate=jobs.candidate_document(root,row,bound,baseline,run,2,tmp_path/'shadow-checkpoints')
    assert any(e['value'].get('event_time_hhmm')=='08:12' for e in candidate['pages'][1]['entities'] if e['type']=='event')
    layout['words'][0]['confidence']=98
    unchanged,applied,hold=jobs.rebind_verified_overlay(payload,[edit],2,'docs/card.json')
    assert unchanged is payload and applied==0 and hold


def test_preview_counts_canonical_open_gap_ids():
    page={'entities': [], 'quality': {'functional_state':'REVIEW_REQUIRED'},
          'gaps':[{'gap_id':'open','status':'OPEN'},{'gap_id':'closed','status':'MANUAL_CLOSED'}]}
    assert set(jobs._gaps(page))=={'open'}
    assert jobs._count(page)=={'ready':0,'gaps':1,'state':'REVIEW_REQUIRED'}


def test_preview_value_multiset_is_not_identity_preservation():
    def event(ident, ts, direction, clock):
        return {'id':ident,'type':'event','value':{'event_ts':ts,'event_kind':direction,'event_time_hhmm':clock}}
    old={'page_ref':'p','geometry':{},'entities':[event('old1','2024-01-02 00:00:00','E','24:00'),event('old2','2024-01-02 00:00:00','E','24:00')], 'gaps':[], 'quality':{'functional_state':'READY'}}
    new=dict(old,entities=[event('new1','2024-01-02 00:00:00','E','24:00'),event('new2','2024-01-02 00:00:00','E','24:00'),event('new3','2024-01-02 00:00:00','E','00:00')])
    base={'detail':{'page':old,'parsed':old,'decisions':[]}}
    status,result=jobs.compare(base,{'pages':[new]},{'documents':[{'pages':[new]}],'decisions':[]},'p')
    assert status=='hold' and not result['prior_READY_preserved']
    assert (result['value_preserved'],result['value_added'],result['value_missing'])==(2,1,0)
    assert (result['lost_ready'],result['added_ready'])==(2,3)
