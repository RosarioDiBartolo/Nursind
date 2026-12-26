from time import monotonic,sleep
from types import SimpleNamespace

import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace import page_reprocess_apply as apply,page_reprocess_review as review
from core.workspace import derived_page_admission as v3
from core.workspace.projection import build_document,identities
from core.workspace.page_reprocess import PageReprocessJobs
from test_page_reprocess_review import manager_fixture,manual_payload
from test_derived_page_admission import prepared as eventless_fixture


def patch_runtime(f,monkeypatch):
    monkeypatch.setattr(apply,'location',lambda *a:(f['ws'].path,f['lot']))
    monkeypatch.setattr(apply,'inventory_token',lambda *a:'inventory')
    monkeypatch.setattr(apply,'require_complete',lambda *a:None)
    monkeypatch.setattr(apply,'load_approved',lambda *a:{})
    monkeypatch.setattr(apply,'resolve_document',lambda *a:dict(document=f['path'],pdf=f['pdf'],doc_json='docs/card.json',source_sha256=f['digest']))


def wait(service,job,receipt):
    end=monotonic()+15
    while monotonic()<end:
        data=service.get(job,receipt)
        if data['status'] in apply.TERMINAL:return data
        sleep(.05)
    pytest.fail('apply job timeout')


def seal(manager,job):
    view=review.build_review(manager,job);assert view['apply_supported'];request=manual_payload(view)
    receipt=review.seal_manual_review(manager,request);assert receipt['apply_supported'] and receipt['publication']=='shadow'
    return dict(job_id=job,receipt_id=receipt['receipt_id'],expected_revision=view['request']['expected_revision'])


def test_generic_rebind_apply_and_exact_rollback(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job)
    with f['ws'].transaction() as db:before=apply._snapshot(db,f['lot'],f['key'],f['ref']);assert f['ws']._revision(db)==f['revision']
    started=service.start(request);assert started['publication']=='pending'
    result=wait(service,job,request['receipt_id']);assert result['status']=='published',result;assert result['summary']['added']==1 and result['summary']['rebound']==2
    assert service.start(request)==result
    with f['ws'].transaction() as db:after=apply._snapshot(db,f['lot'],f['key'],f['ref']);assert after['outside']==before['outside'] and after['lot_ready']==before['lot_ready']+1
    rolled=apply.rollback_local(manager,job,request['receipt_id']);assert rolled['status']=='restored'
    with f['ws'].transaction() as db:assert apply._snapshot(db,f['lot'],f['key'],f['ref'])==before and f['ws']._revision(db)==f['revision']+2


def test_generic_eventless_apply_source_free(tmp_path,monkeypatch):
    f=eventless_fixture(tmp_path,monkeypatch);ws=f['ws'];lot=f['lot'];key=f['key'];ref=f['ref']
    # Synthetic setup only: the v3 test fixture adds a manual sibling event. Remove
    # its test sources and rematerialize baseline to exercise strict source-free UI.
    with ws.transaction(write=True) as db:
        db.execute('DELETE FROM sources WHERE lot=?',(lot,));old=v3.active(db,lot);doc=ws._baseline(db,lot,key)[0][0];ws._write_projection(db,lot,build_document(lot,doc,old,[]),identities(fingerprint(doc),[]));revision=ws._record(db,'fixture_source_free',lot)
    p=f['proposal'];p['identity']['request']['expected_revision']=revision
    with ws.transaction() as db:p['identity']['sources']=v3.source_rows_digest(db,lot,key)
    projected=build_document(lot,p['candidate'],dict(old,document_hashes={key:fingerprint(p['candidate'])}),[]);p['effective_preview']=v3._decode_projection(v3._projection_map(projected)[ref])[0]['page'];p['proposals']=[];p['checksum']=fingerprint({k:v for k,v in p.items() if k!='checksum'})
    manager=PageReprocessJobs(ws,SimpleNamespace(lots={lot:f['root']}),tmp_path/'jobs');job='a'*64;folder=manager._folder(job);folder.mkdir(parents=True);v3.write_json(str(folder/'proposal.json'),p);v3.write_json(str(folder/'status.json'),dict(job_id=job,status='review_required',proposal_ref=job,publication='shadow'))
    monkeypatch.setattr(review,'resolve_document',lambda *a:dict(document=f['path'],pdf=f['pdf'],doc_json='docs/card.json',source_sha256=f['digest']));monkeypatch.setattr(review,'load_approved',lambda *a:{})
    patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job);service.start(request);result=wait(service,job,request['receipt_id']);assert result['status']=='published',result;assert result['summary']['added']==2 and result['summary']['rebound']==0


@pytest.mark.parametrize('bad',['arbitrary_receipt','stale','wrong_revision'])
def test_apply_rejects_bad_receipt_or_cas(tmp_path,monkeypatch,bad):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job)
    if bad=='arbitrary_receipt':request['receipt_id']='c'*64
    if bad=='wrong_revision':request['expected_revision']+=1
    if bad=='stale':f['ws'].edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF')
    with pytest.raises(ValueError):service.start(request)
    assert not list(manager._folder(job).glob('apply-*'))


def test_apply_pointer_failure_and_recovery(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job);write=apply._json
    def fail(path,payload):
        if path==f['pointer']:raise OSError('fixture pointer interruption')
        write(path,payload)
    monkeypatch.setattr(apply,'_json',fail);service.start(request);result=wait(service,job,request['receipt_id']);assert result['status']=='recovery_required' and v3.pending_path(f['root']).exists()
    monkeypatch.setattr(apply,'_json',write);recovered=apply.recover_local(manager,job,request['receipt_id']);assert recovered['status']=='published' and not v3.pending_path(f['root']).exists()


def test_generic_midtransaction_failure_preserves_backup_and_old_state(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job);snapshot=apply._snapshot;calls=[]
    with f['ws'].transaction() as db:before=snapshot(db,f['lot'],f['key'],f['ref'])
    def fail(*args):
        calls.append(True)
        if len(calls)==2:raise OSError('fixture failure after protected SQL updates')
        return snapshot(*args)
    monkeypatch.setattr(apply,'_snapshot',fail);service.start(request);result=wait(service,job,request['receipt_id']);assert result['status']=='failed';assert not v3.pending_path(f['root']).exists()
    folder=service._folder(job,request['receipt_id']);assert (folder/'rows.sqlite').exists() and apply._preimage(folder)['before']==before
    with f['ws'].transaction() as db:assert snapshot(db,f['lot'],f['key'],f['ref'])==before and f['ws']._revision(db)==f['revision']


def test_generic_rollback_refuses_later_manual_edit(tmp_path,monkeypatch):
    f,manager,job=manager_fixture(tmp_path,monkeypatch);patch_runtime(f,monkeypatch);service=apply.PageReprocessApplies(manager);request=seal(manager,job);service.start(request);result=wait(service,job,request['receipt_id']);assert result['status']=='published'
    updated=f['ws'].edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF')
    with pytest.raises(ValueError,match='rollback_cas'):apply.rollback_local(manager,job,request['receipt_id'])
    assert f['ws'].page(f['lot'],f['other'])==updated
