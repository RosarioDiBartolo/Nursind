"""Offline multi-run sampling, real parser/OCR adapter and independent comparison."""
import csv
import json
import logging
from pathlib import Path
import subprocess
import sys
import time

import pytest
from reportlab.pdfgen.canvas import Canvas

from core.documents.ocr_options import OcrOptions
from core.documents.workers import extract_and_write
from core.drive.io_json import load_json, write_json
from core.drive.text_extraction_csv import TEXT_EXTRACTION_COLUMNS, TEXT_EXTRACTION_CSV_SUFFIX
from core.events.extraction.service import process_many_text_rows
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.semantic.parsing import publish_from_directory
from core.tools import benchmark_dataset
from core.tools.benchmark_comparison import compare
from core.tools.benchmark_dataset import sample
from core.tools.benchmark_experiment import experiment
from core.tools.benchmark_storage import seal


def build_lot(run, lot):
    root=run/lot/'artifacts'
    docs=root/'documents'
    docs.mkdir(parents=True)
    filename=run/lot/'fixture.pdf'
    pdf=Canvas(str(filename),pagesize=(400,500))
    for day in (12,13):
        pdf.drawString(20,470,'NOVEMBRE 2020')
        pdf.drawString(20,440,f'{day:02d}/11/2020 E07:30 U14:00')
        pdf.showPage()
    pdf.save()
    row=extract_and_write(filename.read_bytes(),dict(file_id='fixture',file_name='fixture.pdf',employee='Test',
        local=True,source_kind='local_pdf',drive_path=str(filename)),str(docs),.72,.08,OcrOptions(enabled=True),
        provenance=dict(source_sha256=file_digest(filename)))
    assert row['status']=='success'
    with (docs/f'fixture{TEXT_EXTRACTION_CSV_SUFFIX}').open('w',encoding='utf-8',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=TEXT_EXTRACTION_COLUMNS,extrasaction='ignore')
        writer.writeheader();writer.writerow(row)
    work=root/'events'
    process_many_text_rows([row],input_dir=str(docs),output_dir=str(work),out_name='events.csv',pages_name='pages.csv')
    with progress_operation('fixture'):
        publish_from_directory(root,work)
    return root, filename


def test_real_benchmark_pipeline_isolated_and_reproducible(tmp_path):
    a,b=tmp_path/'a',tmp_path/'b'
    first,pdf=build_lot(a,'lot');second,_=build_lot(b,'lot')
    manifests={r:file_digest(r/'parsed/run_manifest.json') for r in (first,second)}
    root=tmp_path/'bench'
    assert sample(root,'first',[a,b],count=2,with_pdf=True,offline=True)['status']=='success'
    assert sample(root,'repeat',[b,a],count=2,with_pdf=True,offline=True)['status']=='success'
    dataset=root/'datasets/first'
    manifest=load_json(str(dataset/'manifest.json'))
    repeated=load_json(str(root/'datasets/repeat/manifest.json'))
    assert [d['pages'] for d in manifest['documents']]==[d['pages'] for d in repeated['documents']]
    assert len(manifest['documents'])==2  # round-robin across blocks
    assert all(len(d['pages'])==1 and (dataset/d['pdf']).is_file() for d in manifest['documents'])
    assert all(load_json(str(dataset/d['layout']))['document']['page_count']==2 for d in manifest['documents'])
    # Original PDFs and layout inputs are no longer required after the freeze.
    pdf.write_bytes(b'changed original')
    assert experiment(root,'first','baseline','parser')['status']=='success'
    assert experiment(root,'first','candidate','parser')['status']=='success'
    reference=load_json(str(dataset/'reference.json'))
    # Labels are independent expectations, not copied from the baseline.
    for d in manifest['documents']:
        for p in d['pages']:
            day=11+p['page_no']
            reference['labels'][p['case_id']]['events']=[dict(timestamp=f'2020-11-{day:02d} 07:30',direction='E'),
                                                        dict(timestamp=f'2020-11-{day:02d} 14:00',direction='U')]
    write_json(str(dataset/'reference.json'),reference)
    result=compare(root,'first','baseline','candidate')
    report=load_json(result['report'])
    assert report['labelled']==2 and report['metrics']['baseline']['correct']==4
    assert report['metrics']['candidate']['recall']==1 and report['verdicts']=={'unchanged':2}
    assert compare(root,'first','baseline','candidate')==result
    assert experiment(root,'first','ocr','ocr')['status']=='success'
    parallel = experiment(root,'first','e2e','end-to-end',workers=2,batch_size=1,threshold=1)
    assert parallel['status']=='success'
    result=load_json(parallel['report'])
    assert result['execution']['workers']==2 and result['execution']['pages_extracted']==2
    assert result['execution']['pages_selected']==2 and result['execution']['pages_planned']==2
    assert result['execution']['extraction_scope']=='selected_pages'
    assert result['execution']['pages_frozen_context']==2 and result['execution']['parser_pages']==4
    assert result['execution']['tasks_planned']==result['execution']['tasks_completed']==2
    assert result['execution']['extract_wall_seconds']>0 and result['execution']['resources']['samples']>=2
    assert result['execution']['worker_pids'] and result['ocr_profile']['ocr_calls']==0
    assert result['ocr_profile']['schema']=='ocr-profile.v2'
    assert result['ocr_profile']['page_latency_ms']['count']==0
    for doc in manifest['documents']:
        frozen = load_json(str(dataset/doc['layout']))
        actual = load_json(str(root/'experiments/first/e2e/documents'/doc['id']/'extracted.json'))
        case_no = doc['pages'][0]['page_no']
        assert actual['extraction']['benchmark_scope']['extracted_pages']==[case_no]
        assert actual['layout']['pages'][2-case_no]==frozen['layout']['pages'][2-case_no]
    assert compare(root,'first','e2e','e2e')['status']=='success'
    # No production publications or Workspace databases were modified.
    assert manifests=={r:file_digest(r/'parsed/run_manifest.json') for r in (first,second)}
    assert not list(tmp_path.rglob('.workspace.sqlite'))


def test_failure_integrity_and_cli_modes(tmp_path):
    run=tmp_path/'run';build_lot(run,'lot')
    root=tmp_path/'bench'
    command=[sys.executable,str(Path(__file__).resolve().parents[1]/'src/scripts/benchmark.py'),'--root',str(root)]
    for mode,name in (([],'plain'),(['--verbose'],'verbose'),(['--json'],'json')):
        result=subprocess.run(command+['sample','--run',str(run),'--name',name,'--pages','1',*mode],capture_output=True,text=True,check=True)
        assert 'INFO' in result.stderr and 'stato=success' in result.stderr
        if mode==['--json']:
            assert json.loads(result.stdout)['pages']==1
        else:
            assert 'pages=1' in result.stdout and 'documents=' in result.stdout and 'case_id' not in result.stdout
    dataset=root/'datasets/plain'
    data=load_json(str(dataset/'manifest.json'))
    with pytest.raises(ValueError,match='no frozen PDF'):
        experiment(root,'plain','ocr','ocr')
    (dataset/data['documents'][0]['layout']).write_text('{}',encoding='utf-8')
    assert experiment(root,'plain','bad','parser')['status']=='failed'
    assert compare(root,'plain','bad','bad')['status']=='failed'
    with pytest.raises(ValueError,match='already exists'):
        sample(root,'plain',[run],count=1)


def test_wait_heartbeat_partial_scope_and_reference_absence(tmp_path,monkeypatch,caplog):
    run=tmp_path/'run';build_lot(run,'good')
    (run/'missing').mkdir();(run/'missing/pipeline.json').write_text('{}')
    original=benchmark_dataset._freeze_document
    def slow(*args,**kwargs):
        time.sleep(.10)
        return original(*args,**kwargs)
    monkeypatch.setattr(benchmark_dataset,'_freeze_document',slow)
    monkeypatch.setattr(benchmark_dataset,'progress_operation',lambda stage,**kwargs:progress_operation(stage,interval=.02,**kwargs))
    root=tmp_path/'bench'
    with caplog.at_level(logging.INFO):
        result=sample(root,'partial',[run],count=1)
    assert result['status']=='partial' and result['errors']==1
    assert any('heartbeat' in r.message and 'nessun elemento completato' in r.message for r in caplog.records)
    assert any('stato=partial' in r.message and 'report=' in r.message for r in caplog.records)
    assert experiment(root,'partial','a','parser')['status']=='partial'
    report=load_json(compare(root,'partial','a','a')['report'])
    assert report['labelled']==0 and report['metrics'] is None


def test_population_resolves_once_per_document_and_skips_census(tmp_path,monkeypatch,caplog):
    run=tmp_path/'run';build_lot(run,'good')
    (run/'census'/'mapping').mkdir(parents=True)
    (run/'census'/'pipeline.json').write_text('{}')
    calls=[]
    resolve=benchmark_dataset.resolve_doc_json_path
    def counted(*args,**kwargs):
        calls.append(1)
        return resolve(*args,**kwargs)
    monkeypatch.setattr(benchmark_dataset,'resolve_doc_json_path',counted)
    with caplog.at_level(logging.INFO), progress_operation('test') as progress:
        groups, errors=benchmark_dataset._population([run],(),progress,methods=('normal',))
    assert not errors and len(groups)==1 and len(calls)==1
    assert len(next(iter(groups.values()))['pages'])==2
    assert any('skipped: census/mapping only' in r.message for r in caplog.records)
    assert any('document metadata' in r.message for r in caplog.records)


def test_missing_remote_pdf_has_actionable_error_and_no_orphan_layout(tmp_path,caplog):
    run=tmp_path/'run';artifacts,_=build_lot(run,'lot')
    doc=next((artifacts/'documents/docs').glob('*.json'))
    payload=load_json(str(doc))
    payload['source'].update(local=False,source_kind='drive_pdf')
    write_json(str(doc),payload)
    root=tmp_path/'bench'
    with caplog.at_level(logging.INFO):
        result=sample(root,'missing',[run],count=1,with_pdf=True,offline=True)
    manifest=load_json(result['report'])
    assert result['status']=='failed' and manifest['errors'][0]['error']=='pdf_not_cached'
    assert not list((root/'datasets/missing/inputs').glob('*.json'))
    assert any('--allow-download' in r.message for r in caplog.records)
    assert any('error summary: pdf_not_cached=1' in r.message for r in caplog.records)


def test_pdf_source_download_verifies_bytes_and_reports_errors(tmp_path,monkeypatch):
    from core.tools import ocr_benchmark_sources as source_module
    from core.drive import auth_service
    from hashlib import sha256
    data=b'original PDF bytes'
    case=dict(pdf_sha256=sha256(data).hexdigest(),drive_file_id='fake',lot='lot')
    sources=source_module.BenchmarkSources(tmp_path,tmp_path/'cache')
    monkeypatch.setattr(auth_service,'load_creds',lambda:None)
    monkeypatch.setattr(source_module,'get_drive_service',lambda _:object())
    monkeypatch.setattr(source_module,'download_into',lambda drive,ident,stream:stream.write(data))
    actual,method=sources.acquire(case,tmp_path)
    assert actual.read_bytes()==data and method=='downloaded_verified'
    monkeypatch.setattr(source_module,'download_into',lambda drive,ident,stream:stream.write(b'changed'))
    with pytest.raises(ValueError,match='source_sha256_mismatch'):
        sources.acquire(case,tmp_path)
    def failed(*args):
        raise RuntimeError('private remote message')
    monkeypatch.setattr(source_module,'download_into',failed)
    with pytest.raises(source_module.PdfSourceError,match='Original PDF download failed') as exc:
        sources.acquire(case,tmp_path)
    assert exc.value.code=='drive_download_failed' and 'private remote message' not in str(exc.value)


def test_comparison_counts_duplicates_regressions_and_unavailable_cases(tmp_path):
    from core.tools.benchmark_dataset import SCHEMA, REFERENCE
    from core.tools.benchmark_experiment import SCHEMA as EXPERIMENT
    root=tmp_path/'bench'
    dataset=root/'datasets/synthetic'
    data=seal(dataset/'manifest.json',dict(schema=SCHEMA,status='success',documents=[dict(pages=[
        dict(case_id=c) for c in ('improved','regressed','unknown','failed')])]))
    write_json(str(dataset/'reference.json'),dict(schema=REFERENCE,dataset=data['identity'],labels={
        'improved':dict(clocks=['07:00','07:00']), 'regressed':dict(clocks=[]),
        'unknown':dict(clocks=None),'failed':dict(clocks=['08:00'])}))
    def page(*clocks):return dict(status='success',clocks=list(clocks))
    cases_a={'improved':page('07:00'),'regressed':page(),'unknown':page('08:00'),'failed':page('08:00')}
    cases_b={'improved':page('07:00','07:00'),'regressed':page('09:00'),'unknown':page('09:00'),'failed':dict(status='failed')}
    for name,cases in [('a',cases_a),('b',cases_b)]:
        seal(root/'experiments/synthetic'/name/'result.json',dict(schema=EXPERIMENT,dataset=data['identity'],
            component='ocr',cases=cases,timings={}))
    result=compare(root,'synthetic','a','b')
    report=load_json(result['report'])
    assert result['status']=='partial' and report['compared']==3 and report['labelled']==2
    assert report['metrics']['baseline']['missing']==1 and report['metrics']['candidate']['false_positive']==1
    assert report['verdicts']==dict(unavailable=1,improved=1,regressed=1,unlabelled_changed=1)
    assert report['verdicts_by_layout_kind']['unknown']==report['verdicts']
    assert report['cases']['improved']['added_values']==['07:00']


def test_attribute_event_errors_only_with_unique_matches():
    from collections import Counter
    from core.tools.benchmark_quality import attribute_event_errors
    truth=Counter({('2024-03-01 07:30','E'):2,('2024-03-02 14:00','U'):1,('2024-03-03 09:00','E'):1})
    actual=Counter({('2024-03-01 07:31','E'):2,('2024-03-02 14:00','E'):1,('2024-03-04 09:00','E'):1})
    errors=attribute_event_errors(actual,truth)
    assert errors==dict(date=1,time=2,direction=1,unclassified_missing=0,unclassified_false_positive=0)
    truth=Counter({('2024-03-01 07:30','E'):1,('2024-03-01 07:40','E'):1})
    actual=Counter({('2024-03-01 07:35','E'):1})
    assert attribute_event_errors(actual,truth)==dict(date=0,time=0,direction=0,unclassified_missing=2,unclassified_false_positive=1)


def test_comparison_aggregates_parser_quality_and_flags_unequal_scope(tmp_path):
    from core.tools.benchmark_dataset import SCHEMA, REFERENCE
    from core.tools.benchmark_experiment import SCHEMA as EXPERIMENT
    root=tmp_path/'bench'; dataset=root/'datasets/synthetic'
    data=seal(dataset/'manifest.json',dict(schema=SCHEMA,status='success',documents=[dict(pages=[
        dict(case_id='p1',kind='table',parser='columns'),dict(case_id='p2',kind='empty',parser='none')])]))
    expected=dict(timestamp='2024-03-01 07:30',direction='E')
    write_json(str(dataset/'reference.json'),dict(schema=REFERENCE,dataset=data['identity'],labels={
        'p1':dict(events=[expected]),'p2':dict(events=[])}))
    def page(events,gaps):return dict(status='success',events=events,state='COMPLETE',gaps=gaps)
    a={'p1':page([dict(expected,direction='U')],{'MISSING_EVENT':1}),'p2':page([],{})}
    b={'p1':page([expected],{}),'p2':page([],{})}
    for name,cases,scope,planned in [('a',a,'whole_document',8),('b',b,'selected_pages',2)]:
        seal(root/'experiments/synthetic'/name/'result.json',dict(schema=EXPERIMENT,dataset=data['identity'],
            component='end-to-end',cases=cases,timings={},execution=dict(extraction_scope=scope,pages_planned=planned,
                pages_extracted=planned,parser_pages=8,wall_seconds=1)))
    report=load_json(compare(root,'synthetic','a','b')['report'])
    assert report['quality']['event_errors']['baseline']['direction']==1
    assert report['quality']['event_errors']['candidate']['direction']==0
    assert report['quality']['residual_gaps']=={'baseline':{'MISSING_EVENT':1},'candidate':{}}
    assert report['quality']['pages_without_events']=={'baseline':1,'candidate':1}
    assert report['quality']['documents_without_events_in_selected_pages']=={'baseline':0,'candidate':0}
    assert report['verdicts_by_layout_kind']=={'table':{'improved':1},'empty':{'unchanged':1}}
    assert report['verdicts_by_parser']=={'columns':{'improved':1},'none':{'unchanged':1}}
    assert not report['performance']['comparable_scope'] and 'scope_warning' in report['performance']
    assert 'correct_per_minute' not in report['performance']['candidate']
