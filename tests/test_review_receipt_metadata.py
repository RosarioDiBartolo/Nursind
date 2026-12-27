import json
from core.pipeline.fingerprints import fingerprint
from core.tools.review_receipt_metadata import classify_batch,batch_slice


def package(tmp_path,name='batch_A_1',response=False,fulfilled=False):
    p=tmp_path/name;p.mkdir();page=dict(lot='A',page_ref='doc#p1',revision='rev',source_digest='a'*64,original_page=1)
    batch_id=fingerprint(['/run','A',name,[(page['page_ref'],page['revision'])]])
    (p/'batch.json').write_text(json.dumps(dict(batch_id=batch_id,name=name,lot='A',pages=1,csv='response.csv')))
    (p/'manifest.json').write_text(json.dumps(dict(run='/run',pages=[page])))
    if response:
        (p/'response.csv').write_text('NOT READ BY CLASSIFIER')
    if fulfilled:
        a=p/'attempts'/'one';a.mkdir(parents=True);(a/'attempt.json').write_text(json.dumps(dict(batch_id=batch_id,result={'fulfilled':[['doc#p1','rev']]})))
    return p


def test_generated_only_not_reviewed_and_response_only_hold(tmp_path):
    a=package(tmp_path);b=package(tmp_path,'batch_A_2',response=True)
    x=classify_batch(a);y=classify_batch(b)
    assert x['status']=='PREPARED_NO_DISPATCH_EVIDENCE' and not x['fulfilled'] and not x['hold']
    assert y['status']=='RESPONSE_FILE_UNATTESTED' and len(y['hold'])==1 and not y['fulfilled']


def test_fulfilled_explicit_receipt_and_physical_dedup_resume(tmp_path):
    a=package(tmp_path,fulfilled=True);b=package(tmp_path,'batch_A_2',response=True)
    plan={'pending_sources':[{'path':str(x),'channel':'distributed_review'} for x in [a,b,a]]}
    first=batch_slice(plan,max_batches=1);assert first['remaining_unclassified']==1
    final=batch_slice(plan,checkpoint=first,max_batches=1)
    assert final['unique_fulfilled_metadata_physical']==1 and final['unique_dispatch_hold_physical']==0
    assert final['remaining_unclassified']==0 and not final['inventory_complete']



def test_metadata_cli_preserves_diagnostic_checkpoint(tmp_path,capsys):
    import hashlib
    from core.tools.review_receipt_metadata import main
    a=package(tmp_path);plan=tmp_path/'plan.json'; raw=json.dumps({'pending_sources':[{'path':str(a),'channel':'distributed_review'}]}).encode();plan.write_bytes(raw)
    out=tmp_path/'metadata.json';args=['--receipt-plan',str(plan),'--receipt-plan-sha256',hashlib.sha256(raw).hexdigest(),'--out',str(out),'--max-batches','1','--json']
    assert main(args)==0;result=json.loads(capsys.readouterr().out)
    assert result['publication']=='DIAGNOSTIC_ONLY' and not result['inventory_complete']
    assert main(args+['--resume'])==0;assert json.loads(capsys.readouterr().out)['remaining_unclassified']==0


def test_checkpoint_slices_exact_bytes_order_seed_and_counts(tmp_path, capsys, monkeypatch):
    import hashlib
    import core.tools.review_receipt_metadata as module
    paths=[package(tmp_path,f'batch_A_{i}',response=i%2==0,fulfilled=i%3==0) for i in range(1,8)]
    plan=tmp_path/'plan.json'; raw=json.dumps({'pending_sources':[{'path':str(x),'channel':'distributed_review'} for x in paths+[paths[0]]]}).encode(); plan.write_bytes(raw)
    common=['--receipt-plan',str(plan),'--receipt-plan-sha256',hashlib.sha256(raw).hexdigest(),'--max-batches','64','--json']
    prior=tmp_path/'prior.json'; sliced=tmp_path/'sliced.json'; seed=tmp_path/'seed.json'
    assert module.main(common+['--out',str(prior)])==0
    expected=prior.read_bytes(); capsys.readouterr()
    original=module.batch_slice; calls=[]
    def logged(*args,**kwargs):
        calls.append(kwargs['max_batches']);return original(*args,**kwargs)
    monkeypatch.setattr(module,'batch_slice',logged)
    assert module.main(common+['--out',str(sliced),'--checkpoint-every','4'])==0
    assert sliced.read_bytes()==expected and hashlib.sha256(sliced.read_bytes()).digest()==hashlib.sha256(expected).digest()
    assert calls==[3,3,3]  # final slice consumes only one actual item
    capsys.readouterr();calls.clear()
    assert module.main(common+['--max-batches','2','--out',str(seed)])==0
    seeded=tmp_path/'seeded.json'
    assert module.main(common+['--out',str(seeded),'--seed-checkpoint',str(seed),'--checkpoint-every','4'])==0
    assert seeded.read_bytes()==expected
    assert json.loads(seeded.read_bytes())['cursor']==7


def test_checkpoint_interrupted_atomic_write_repeats_at_most_n_minus_one(tmp_path, monkeypatch, capsys):
    import hashlib
    import contextlib
    import pytest
    import core.tools.review_receipt_metadata as module
    from core.drive import fs_utils
    paths=[package(tmp_path,f'batch_A_{i}',response=True) for i in range(1,8)]
    plan=tmp_path/'plan.json';raw=json.dumps({'pending_sources':[{'path':str(x),'channel':'distributed_review'} for x in paths]}).encode();plan.write_bytes(raw)
    common=['--receipt-plan',str(plan),'--receipt-plan-sha256',hashlib.sha256(raw).hexdigest(),'--max-batches','64','--checkpoint-every','4','--json']
    expected=tmp_path/'expected.json'; assert module.main(common+['--out',str(expected)])==0; capsys.readouterr()
    out=tmp_path/'crash.json'; original=fs_utils.atomic_output; writes=[]
    @contextlib.contextmanager
    def interrupted(*args,**kwargs):
        with original(*args,**kwargs) as stream:
            yield stream
            writes.append(1)
            if len(writes)==2:raise KeyboardInterrupt('simulated before atomic publish')
    monkeypatch.setattr(fs_utils,'atomic_output',interrupted)
    with pytest.raises(KeyboardInterrupt):module.main(common+['--out',str(out)])
    assert json.loads(out.read_bytes())['cursor']==3
    monkeypatch.setattr(fs_utils,'atomic_output',original)
    original_classify=module.classify_batch; repeated=[]
    def logged(path):repeated.append(path);return original_classify(path)
    monkeypatch.setattr(module,'classify_batch',logged)
    assert module.main(common+['--out',str(out),'--resume'])==0
    assert len(repeated)==4  # 3 previously uncommitted + 1 genuinely new
    assert out.read_bytes()==expected.read_bytes()



def test_progress_advances_real_cursor_delta_on_last_short_slice(tmp_path, monkeypatch):
    import hashlib
    import contextlib
    from core.tools import review_receipt_metadata as module
    from core.pipeline import progress as progress_module
    paths=[package(tmp_path,f'batch_A_{i}') for i in range(1,8)]
    raw=json.dumps({'pending_sources':[{'path':str(x),'channel':'distributed_review'} for x in paths]}).encode()
    plan=tmp_path/'plan.json';plan.write_bytes(raw); deltas=[]
    class Probe:
        def set_activity(self,*args):pass
        def advance(self,n):deltas.append(n)
        def finish(self,**kwargs):pass
    @contextlib.contextmanager
    def operation(*args,**kwargs):yield Probe()
    monkeypatch.setattr(progress_module,'progress_operation',operation)
    assert module.main(['--receipt-plan',str(plan),'--receipt-plan-sha256',hashlib.sha256(raw).hexdigest(),'--out',str(tmp_path/'out.json'),'--max-batches','64','--checkpoint-every','4'])==0
    assert deltas==[3,3,1]
