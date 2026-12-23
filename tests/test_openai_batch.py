"""Offline Batch transport tests: no credentials or real OpenAI jobs."""
import json
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from core.integration.benchmark_input import benchmark_pages
from core.integration.openai_batch_plan import prepare_batch_run,load_plan
from core.integration.openai_batch import advance_batches,wait_for_batches
from core.pipeline.task_store import run_lease
from test_openai_benchmark import pdf_bytes,response


def pages(tmp_path,count=3):
    package=tmp_path/'input.zip'
    with ZipFile(package,'w') as archive:
        entries=[]
        for i in range(count):
            name=f'pages/{i}.pdf'
            archive.writestr(name,pdf_bytes())
            entries.append(dict(page_ref=f'doc#p{i+1}',revision='rev',source_digest='source',
                                original_page=i+1,pdf=name,lot='LOT'))
        archive.writestr('manifest.json',json.dumps({'pages':entries}))
    return benchmark_pages([package])


def batch_object(**values):
    defaults=dict(endpoint='/v1/responses',output_file_id=None,error_file_id=None,
                  errors=None,metadata={},request_counts={})
    defaults.update(values)
    return SimpleNamespace(**defaults,model_dump=lambda **_:dict(defaults))


class FakeClient:
    def __init__(self):
        self.uploads={};self.jobs={};self.contents={};self.expected={}
        self.created=0;self.upload_calls=0
        self.lose_create=False;self.fail_upload=False;self.unknown_id=False
        self.final_status='completed';self.omit_last=False
        self.expected_properties={'page_type','observations'}
        self.response_factory=lambda time:response([{'type':'event','time':time,'direction':None,'day':None}])
        self.files=SimpleNamespace(create=self.upload,content=self.content)
        self.batches=SimpleNamespace(create=self.create,retrieve=self.retrieve,list=lambda **_:list(self.jobs.values()))
        self.responses=SimpleNamespace(create=lambda **_:pytest.fail('Standard responses.create must never be used'))

    def upload(self,*,file,purpose):
        self.upload_calls+=1
        if self.fail_upload:
            raise TimeoutError('private upload detail')
        assert purpose=='batch'
        name,handle=file;data=handle.read();file_id=f'file-{self.upload_calls}'
        self.uploads[file_id]=dict(name=name,bytes=data,rows=[json.loads(line) for line in data.splitlines()])
        return SimpleNamespace(id=file_id)

    def create(self,**kwargs):
        assert kwargs['endpoint']=='/v1/responses' and kwargs['completion_window']=='24h'
        self.created+=1
        job=batch_object(id=f'batch-{self.created}',status='validating',**kwargs)
        self.jobs[job.id]=job
        if self.lose_create:
            self.lose_create=False
            raise TimeoutError('accepted remotely but connection lost')
        return job

    def retrieve(self,ident):
        job=self.jobs[ident];rows=[]
        requests=self.uploads[job.input_file_id]['rows']
        for i,request in enumerate(requests):
            assert request['method']=='POST' and request['url']=='/v1/responses'
            body=request['body']
            assert body['model']=='gpt-6.1-terra' and body['reasoning']=={'effort':'low'}
            assert set(body['text']['format']['schema']['properties'])==self.expected_properties
            assert body['input'][0]['content'][0]['file_data'].startswith('data:application/pdf;base64,')
            custom=request['custom_id'];time=f'{int(custom[:2],16)%24:02d}:06'
            self.expected[custom]=time
            raw=self.response_factory(time)
            rows.append(dict(custom_id='unknown' if self.unknown_id else custom,
                response={'status_code':200,'body':raw},error=None))
        if self.omit_last:
            rows=rows[:-1]
        file_id=ident+'-output'
        self.contents[file_id]=''.join(json.dumps(r)+'\n' for r in reversed(rows)).encode()
        updated=batch_object(id=job.id,input_file_id=job.input_file_id,metadata=job.metadata,
            status=self.final_status,output_file_id=file_id)
        self.jobs[ident]=updated
        return updated

    def content(self,ident):
        data=self.contents[ident]
        return SimpleNamespace(iter_bytes=lambda:iter([data[:20],data[20:]]))


def finish(output,client,max_inflight=1):
    for _ in range(20):
        report=advance_batches(output,client,max_inflight=max_inflight)
        if report['finished'] or report['needs_attention']:
            return report
    pytest.fail('Coordinator did not finish')


def test_real_batch_endpoints_resumable_waves_unordered_output_and_existing_contract(tmp_path):
    output=tmp_path/'run';items=pages(tmp_path)
    planned=prepare_batch_run(items,output,run_id='batch-test',max_requests=1)
    assert planned['pages']==3 and planned['jobs']==3
    assert not list(output.rglob('*.jsonl'))  # local preparation creates no bulky input copies
    client=FakeClient()
    first=advance_batches(output,client,max_inflight=1)
    assert client.created==1 and first['status']=='pending'
    assert not (output/'observations.json').exists()
    assert not list((output/'requests').glob('*.jsonl'))
    prepare_batch_run(items,output,run_id='batch-test',max_requests=1)  # kernel restart
    report=finish(output,client)
    assert report['mode']=='openai_batch' and report['status']=='success'
    assert report['counts']=={'succeeded':3,'failed':0,'pending':0}
    payload=json.loads((output/'observations.json').read_text())
    assert payload['schema']=='nursind.observations.v2' and payload['source']['agent']=='openai_batch'
    state=load_plan(output)
    for row in report['pages']:
        page=next(p for p in payload['pages'] if p['page_ref']==row['page_ref'])
        assert page['observations'][0]['time']==client.expected[row['custom_id']]
        assert page['metadata']['document_classification']=={'page_type':'attendance'}
    assert all(j.get('batch_id') for j in state['jobs'])
    finish(output,client)
    assert client.created==3 and client.upload_calls==3
    assert not list(output.rglob('history.json'))


def test_lost_create_response_is_recovered_without_a_second_generation(tmp_path):
    output=tmp_path/'run';prepare_batch_run(pages(tmp_path,1),output,run_id='uncertain')
    client=FakeClient();client.lose_create=True
    report=advance_batches(output,client)
    assert report['status']=='needs_attention' and client.created==1
    report=advance_batches(output,client)
    assert report['status']=='success' and client.created==1 and client.upload_calls==1


def test_unknown_send_is_never_blindly_retried(tmp_path):
    output=tmp_path/'run';prepare_batch_run(pages(tmp_path,1),output,run_id='unknown')
    client=FakeClient();client.lose_create=True
    advance_batches(output,client);client.jobs.clear()
    report=advance_batches(output,client)
    assert report['status']=='needs_attention' and client.created==1


def test_upload_error_requires_explicit_retry_and_cannot_create_duplicate_batches(tmp_path):
    output=tmp_path/'run';prepare_batch_run(pages(tmp_path,1),output,run_id='upload')
    client=FakeClient();client.fail_upload=True
    assert advance_batches(output,client)['needs_attention']
    client.fail_upload=False
    advance_batches(output,client)
    assert client.upload_calls==1 and client.created==0
    advance_batches(output,client,retry_uploads=True)
    assert finish(output,client)['status']=='success' and client.created==1


def test_file_byte_limit_splits_jobs_without_losing_or_repeating_pages(tmp_path):
    from core.integration.openai_benchmark import request_body,request_settings
    items=pages(tmp_path)
    single=len((json.dumps(dict(custom_id='a'*64,method='POST',url='/v1/responses',
        body=request_body(items[0],request_settings('limits'))),ensure_ascii=False,separators=(',',':'))+'\n').encode())
    output=tmp_path/'run'
    prepare_batch_run(items,output,run_id='limits',max_requests=3,max_file_bytes=single+100)
    client=FakeClient();assert finish(output,client)['status']=='success'
    ids=[r['custom_id'] for f in client.uploads.values() for r in f['rows']]
    assert len(ids)==len(set(ids))==3
    assert all(len(f['bytes'])<=single+100 for f in client.uploads.values())


def test_expired_job_retains_partial_results_and_marks_missing_pages_as_errors(tmp_path):
    output=tmp_path/'run';prepare_batch_run(pages(tmp_path,2),output,run_id='expired')
    client=FakeClient();client.final_status='expired';client.omit_last=True
    report=finish(output,client)
    assert report['status']=='partial' and report['counts']['failed']==1
    payload=json.loads((output/'observations.json').read_text())
    failed=next(p for p in payload['pages'] if p['status']=='error')
    assert failed['observations']==[] and 'document_classification' not in failed['metadata']


def test_foreign_custom_id_and_changed_configuration_are_rejected(tmp_path):
    output=tmp_path/'run';items=pages(tmp_path,1)
    prepare_batch_run(items,output,run_id='scope')
    with pytest.raises(ValueError,match='altra configurazione'):
        prepare_batch_run(items,output,run_id='changed')
    client=FakeClient();client.unknown_id=True
    advance_batches(output,client)
    with pytest.raises(ValueError,match='custom_id fuori'):
        advance_batches(output,client)
    assert not (output/'observations.json').exists()


def test_wait_can_return_pending_without_resubmitting_and_writers_are_locked(tmp_path):
    output=tmp_path/'run';prepare_batch_run(pages(tmp_path,1),output,run_id='wait')
    client=FakeClient()
    report=wait_for_batches(output,client,max_wait_seconds=0)
    assert report['status']=='pending' and client.created==1
    with run_lease(output/'.batch.lock'):
        with pytest.raises(RuntimeError):
            advance_batches(output,client)


def test_extended_batch_keeps_period_positions_and_rejects_mixing_old_checkpoint(tmp_path):
    from core.integration.benchmark_extended_contract import CONTRACT
    from test_benchmark_extended_contract import extended_response
    items=pages(tmp_path,2)
    output=tmp_path/'new-run'
    plan=prepare_batch_run(items,output,run_id='new-contract',contract=CONTRACT)
    assert plan['contract']==CONTRACT
    client=FakeClient()
    client.expected_properties={'page_type','period','observations'}
    client.response_factory=lambda time:extended_response(observations=[dict(
        type='event',time=time,day=3,direction=None,date=None,bbox=[0.1,0.2,0.3,0.25])])
    report=finish(output,client)
    assert report['status']=='success' and report['contract']==CONTRACT
    assert report['counts']=={'succeeded':2,'failed':0,'pending':0}
    payload=json.loads((output/'observations.json').read_text())
    for page in payload['pages']:
        period,event=page['observations']
        assert period['type']=='period' and period['value']=='2023-01'
        assert event['bbox']==[0.1,0.2,0.3,0.25]
        assert event['date'] is None and event['direction'] is None
    finish(output,client)
    assert client.created==1
    old=tmp_path/'old-run'
    prepare_batch_run(items,old,run_id='old-contract')
    with pytest.raises(ValueError,match='altra configurazione'):
        prepare_batch_run(items,old,run_id='old-contract',contract=CONTRACT)
    assert 'contract' not in load_plan(old)['config']['settings']
    assert not list(output.rglob('history.json'))



def test_category_batch_exports_metadata_without_extra_observations(tmp_path):
    from core.integration.benchmark_extended_contract import CATEGORY_CONTRACT
    from test_benchmark_extended_contract import extended_response
    output=tmp_path/'category-run'
    prepare_batch_run(pages(tmp_path,2),output,run_id='category',contract=CATEGORY_CONTRACT)
    client=FakeClient();client.expected_properties={'page_type','period','observations','non_attendance_category'}
    client.response_factory=lambda time:extended_response(page_type='non_attendance',period=None,
        observations=[],non_attendance_category='documento_identita')
    report=finish(output,client)
    assert report['status']=='success' and report['counts']['succeeded']==2
    for p in json.loads((output/'observations.json').read_text())['pages']:
        assert p['observations']==[]
        assert p['metadata']['document_classification']['non_attendance_category']=='documento_identita'
    assert all(p['document_classification']['non_attendance_category']=='documento_identita' for p in report['pages'])
