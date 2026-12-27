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
