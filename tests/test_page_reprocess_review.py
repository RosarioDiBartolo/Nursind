from types import SimpleNamespace

import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace import page_reprocess_review as review
from core.workspace import derived_geometry_rebind as r,derived_page_admission as v3
from core.workspace.page_reprocess import PageReprocessJobs
from test_derived_geometry_rebind import prepared


def manager_fixture(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);p=f['proposal'];job='b'*64
    # Synthetic example: header month is text, not an extra punch.
    w=p['layout']['words'][0];p['proposals']=[dict(word_index=w['word_index'],original=w['text'],candidate_scope='other_text',status='unresolved',bbox=[w[k] for k in ('x0','y0','x1','y1')])]
    p['summary']['regional_recovery']['unresolved']=1;p['checksum']=fingerprint({k:v for k,v in p.items() if k!='checksum'})
    manager=PageReprocessJobs(f['ws'],SimpleNamespace(lots={f['lot']:f['root']}),tmp_path/'jobs');folder=manager._folder(job);folder.mkdir(parents=True)
    v3.write_json(str(folder/'proposal.json'),p);v3.write_json(str(folder/'status.json'),dict(job_id=job,status='hold',proposal_ref=job,progress=100,publication='shadow'))
    monkeypatch.setattr(review,'resolve_document',lambda *a:dict(document=f['path'],pdf=f['pdf'],doc_json='docs/card.json',source_sha256=f['digest']));monkeypatch.setattr(review,'load_approved',lambda *a:{})
    return f,manager,job


def manual_payload(view):
    return dict(job_id=view['job_id'],review_token=view['review_token'],expected_revision=view['request']['expected_revision'],
        events=[dict(item_token=x['item_token'],observed=x['value'],confirmed=True) for x in view['additions']],
        rebind=[dict(item_token=x['item_token'],observed=x['new']['value'],confirmed=True) for x in view['rebind']],
        gaps=[dict(item_token=x['item_token'],confirmed=True,reason='visual exact fixture') for x in view['gaps']],
        roi=[dict(item_token=x['item_token'],disposition='VERIFIED_NON_PUNCH',reason='printed month header, not a punch') for x in view['roi']])


def test_exact_visual_review_and_sealed_receipt_no_workspace_write(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);view=review.build_review(manager,job)
    assert view['eligible_for_visual_review'] and view['apply_supported'] and len(view['rebind'])==2 and len(view['additions'])==1 and len(view['roi'])==1
    assert all(x['old']['original_pdf_region'] and x['new']['original_pdf_region'] for x in view['rebind'])
    assert view['additions'][0]['original_pdf_region'] and view['roi'][0]['original_pdf_region']
    payload=manual_payload(view);result=review.seal_manual_review(manager,payload)
    assert result['status']=='APPROVAL_SEALED' and result['publication']=='shadow' and result['apply_supported']
    assert review.seal_manual_review(manager,payload)==result
    receipt=v3.load_json(str(manager._folder(job)/f"approval-{result['receipt_id']}.json"));assert fingerprint({k:v for k,v in receipt.items() if k!='checksum'})==result['receipt_id']
    with f['ws'].transaction() as db:assert f['ws']._revision(db)==f['revision'] and v3.active(db,f['lot'])==f['old']
    # The receipt is actually structurally accepted by the protected engine in the isolated synthetic Workspace, not a cosmetic checkbox.
    new=r.promote_geometry_rebind(f['root'],v3.load_json(str(manager._folder(job)/'proposal.json')),receipt['approval'])
    assert new['generation']!=f['old']['generation']


@pytest.mark.parametrize('bad',['blank','wrong_clock','missing_pair','wrong_token','unresolved_roi','stale'])
def test_manual_review_rejects_blank_wrong_partial_or_stale_approval(tmp_path,monkeypatch,bad):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);view=review.build_review(manager,job);p=manual_payload(view)
    if bad=='blank':p['events']=[{'confirmed':True}]
    if bad=='wrong_clock':p['events'][0]['observed']['time']='00:00'
    if bad=='missing_pair':p['rebind'].pop()
    if bad=='wrong_token':p['review_token']='x'
    if bad=='unresolved_roi':p['roi'][0]['disposition']='UNREADABLE'
    if bad=='stale':f['ws'].edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF')
    with pytest.raises(ValueError):review.seal_manual_review(manager,p)
    assert not list(manager._folder(job).glob('approval-*.json'))
    assert v3.load_json(str(f['pointer']))==f['old']


def test_source_bearing_preview_is_visible_but_ineligible(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch)
    changed=f['ws'].edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF')
    path=manager._folder(job)/'proposal.json';p=v3.load_json(str(path));p['identity']['request']['expected_revision']=changed['revision']
    with f['ws'].transaction() as db:p['identity']['sources']=v3.source_rows_digest(db,f['lot'],f['key'])
    p['checksum']=fingerprint({k:v for k,v in p.items() if k!='checksum'});v3.write_json(str(path),p)
    view=review.build_review(manager,job);assert not view['eligible_for_visual_review'] and 'protected_source_or_prior_scope' in view['reasons']
    with pytest.raises(ValueError,match='ineligible'):review.seal_manual_review(manager,manual_payload(view))


def test_api_review_routes_with_apply(tmp_path,monkeypatch):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    from core.workspace.store import Workspace
    from test_manual_period import setup
    root=tmp_path/'Block'/'lot';setup(root,has_period=True);ws=Workspace(tmp_path/'.workspace.sqlite');ws.import_lot('Block/lot',root)
    from core.workspace.page_reprocess_apply import PageReprocessApplies
    monkeypatch.setattr(PageReprocessApplies,'start',lambda self,p:dict(status='running',publication='pending'))
    monkeypatch.setattr(PageReprocessApplies,'get',lambda self,job,receipt:dict(status='published',publication='committed'))
    monkeypatch.setattr(review,'build_review',lambda m,job:dict(job_id=job,apply_supported=True))
    monkeypatch.setattr(review,'seal_manual_review',lambda m,p:dict(status='APPROVAL_SEALED',apply_supported=True))
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        route='/api/workspace/page-reprocess/review'
        assert client.get(route,params={'job_id':'a'*64}).json()['apply_supported'] is True
        assert client.post(route+'/approve',json={'job_id':'a'*64}).status_code==201
        assert client.post('/api/workspace/page-reprocess/apply',json={'job_id':'a'*64}).status_code==202
        assert client.get('/api/workspace/page-reprocess/apply',params={'job_id':'a'*64,'receipt_id':'b'*64}).json()['status']=='published'
        assert client.get('/api/explorer',params={'lot':'Block/lot','doc':'card.json','page':1,'stage':'effective'}).json()['page_reprocess_review_supported'] is True
