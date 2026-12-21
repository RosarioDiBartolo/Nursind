"""Portable review round-trip and physical-page duplicate safeguards."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile

import pytest

from core.integration.benchmark_input import benchmark_pages
from core.integration.review_page_identity import load_page_pdf
from core.integration.review_package import prepare_package, package_manifest
from core.integration.review_receive import receive_review
from core.integration.review_page_identity import unique_pages
from core.integration.openai_benchmark import run_benchmark
from test_distributed_review import setup_lot
from test_semantic_pipeline import publish_parsed
from test_openai_benchmark import Client, response


def item(ref='doc#p1', lot='LOT', revision='rev', digest='source'):
    return dict(context=dict(page_ref=ref,lot=lot,revision=revision,source_digest=digest,
                             original_page=1),pdf=b'PDF',pdf_sha256=sha256(b'PDF').hexdigest(),batch='x')


def test_duplicate_source_page_keeps_all_assignments_and_no_event_dedup():
    pages = unique_pages([item(),item(),item('other#p1',lot='OTHER')])
    assert len(pages) == 1 and len(pages[0]['context']['assignments']) == 2
    assert len(unique_pages([item(),item('different#p1',digest='different')])) == 2


def test_changed_page_content_is_not_treated_as_an_export_id_difference():
    import pymupdf
    items=[]
    for text in ('Original content','Changed content'):
        with pymupdf.open() as document:
            document.new_page().insert_text((20,30),text)
            data=document.tobytes()
        value=item();value.update(pdf=data,pdf_sha256=sha256(data).hexdigest())
        items.append(value)
    with pytest.raises(ValueError,match='contenuti PDF differenti'):
        unique_pages(items)


@pytest.mark.parametrize('change', ['revision','pdf','alias'])
def test_conflicting_duplicates_are_not_silently_selected(change):
    a, b = item(), item()
    if change == 'revision':
        b['context']['revision'] = 'another-revision'
    elif change == 'pdf':
        b['pdf_sha256'] = 'changed'
    else:
        b['context']['assignments'] = [{**b['context'],'source_digest':'different'}]
    with pytest.raises(ValueError):
        unique_pages([a,b])


def test_prepare_colab_receive_and_repeat_are_traceable_and_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    root,_ = setup_lot(tmp_path,'LOT')
    package = tmp_path/'review.zip'
    result = prepare_package(tmp_path,package)
    assert result['pages'] == 1
    manifest = package_manifest(package)
    assert manifest['selection'] == 'review_required'
    pages = benchmark_pages([package,package])
    assert len(pages) == 1 and 'pdf' not in pages[0]
    assert load_page_pdf(pages[0]).startswith(b'%PDF')
    client = Client(response([{'type':'event','time':'07:30','direction':'E','day':12}]))
    run_benchmark(pages,tmp_path/'inference',client,run_id='synthetic-roundtrip')
    payload = tmp_path/'inference/observations.json'
    preview = receive_review(tmp_path,package,payload,ingest=False)
    assert preview['status']=='success' and preview['persisted']==0
    assert not (root/'integration/history.json').exists()
    actual = receive_review(tmp_path,package,payload)
    assert actual['status']=='success' and actual['persisted']==2
    history = json.loads((root/'integration/history.json').read_text())
    assert all(r['operation']=='OBSERVE_DOCUMENT' for r in history)
    assert all(r['batch_id']==manifest['package_id'] for r in history)
    assert receive_review(tmp_path,package,payload)['persisted']==0
    assert len(json.loads((root/'integration/history.json').read_text()))==len(history)
    with pytest.raises(ValueError,match='gia esistente'):
        prepare_package(tmp_path,package)


def test_conflicting_response_duplicates_and_wrong_digest_do_not_write_history(tmp_path,monkeypatch):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    root,_=setup_lot(tmp_path,'LOT')
    package=tmp_path/'review.zip'
    prepare_package(tmp_path,package)
    context=package_manifest(package)['pages'][0]
    p={k:context[k] for k in ('page_ref','revision','source_digest')}
    p.update(status='ok',observations=[])
    payload=dict(schema='nursind.observations.v2',source={'type':'ai','model':'synthetic'},pages=[p])
    response_path=tmp_path/'observations.json'
    conflict=deepcopy(p);conflict['status']='error'
    payload['pages'].append(conflict)
    response_path.write_text(json.dumps(payload))
    with pytest.raises(ValueError,match='discordanti'):
        receive_review(tmp_path,package,response_path)
    assert not (root/'integration/history.json').exists()
    payload['pages']=[{**p,'source_digest':'incorrect'}]
    response_path.write_text(json.dumps(payload))
    with pytest.raises(ValueError,match='fuori dal pacchetto'):
        receive_review(tmp_path,package,response_path)
    assert not (root/'integration/history.json').exists()


def test_alias_change_reuses_one_physical_inference_checkpoint(tmp_path):
    from test_openai_benchmark import page
    client=Client()
    original=page()
    run_benchmark([original],tmp_path,client,run_id='same-physical-page')
    original['context']['assignments']=[{**original['context'],'lot':'OTHER'}]
    run_benchmark([original],tmp_path,client,run_id='same-physical-page')
    assert len(client.calls)==1


def test_receive_completes_unknown_directions_with_durable_provenance(tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    root, _ = setup_lot(tmp_path, 'LOT')
    package = tmp_path / 'review.zip'
    prepare_package(tmp_path, package)
    context = package_manifest(package)['pages'][0]
    page = {k: context[k] for k in ('page_ref', 'revision', 'source_digest')}
    page.update(status='ok', observations=[
        dict(type='event', time='07:30', direction=None, day=12),
        dict(type='event', time='14:00', direction='E', day=12)])
    path = tmp_path / 'observations.json'
    raw = json.dumps(dict(schema='nursind.observations.v2',
                         source={'type': 'ai', 'model': 'synthetic'}, pages=[page, page]))
    path.write_text(raw)
    preview = receive_review(tmp_path, package, path, ingest=False)
    assert preview['inferred_directions'] == 1
    assert not (root / 'integration/history.json').exists()
    result = receive_review(tmp_path, package, path)
    assert result['status'] == 'success' and result['persisted'] == 3
    history = json.loads((root / 'integration/history.json').read_text())
    assert [r['direction'] for r in history if r['type'] == 'event'] == ['U', 'E']
    receipt = next(r for r in history if r['type'] == 'page')
    audit = receipt['metadata']['direction_inference']
    assert audit['policy'] == 'page-alternation-v1'
    assert audit['events'] == [dict(input_index=1, original_direction=None,
                                    direction='U', anchor_input_index=2)]
    assert all(r['operation'] == 'OBSERVE_DOCUMENT' for r in history)
    assert receive_review(tmp_path, package, path)['persisted'] == 0
    assert path.read_text() == raw


def test_same_original_pdf_across_lots_is_read_once_and_received_for_each_lot(tmp_path,monkeypatch):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    first,_=setup_lot(tmp_path,'FIRST')
    second,_=setup_lot(tmp_path,'SECOND')
    source=json.loads((first/'documents/docs/card.json').read_text())
    other_path=second/'documents/docs/card.json'
    other=json.loads(other_path.read_text())
    other['source']=source['source']
    other['extraction']['source_sha256']=source['extraction']['source_sha256']
    other_path.write_text(json.dumps(other))
    publish_parsed(second)
    package=tmp_path/'review.zip'
    prepared=prepare_package(tmp_path,package)
    assert prepared['pages']==1 and prepared['assignments']==2 and prepared['duplicates']==1
    primary=package_manifest(package)['pages'][0]
    p={k:primary[k] for k in ('page_ref','revision','source_digest')}
    p.update(status='ok',observations=[])
    response_path=tmp_path/'response.json'
    response_path.write_text(json.dumps(dict(schema='nursind.observations.v2',
        source={'type':'ai','model':'synthetic'},pages=[p,p])))
    result=receive_review(tmp_path,package,response_path)
    assert result['persisted']==2 and result['duplicate_responses_skipped']==1
    assert len(result['lots'])==2
    assert all(len(json.loads((r/'integration/history.json').read_text()))==1 for r in (first,second))


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_prepare_cli_default_verbose_and_json_are_bounded(tmp_path,monkeypatch,mode):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    setup_lot(tmp_path,'LOT')
    cli=Path(__file__).resolve().parents[1]/'src/scripts/review.py'
    result=subprocess.run([sys.executable,str(cli),'prepare','--run',str(tmp_path),
        '--out',str(tmp_path/'review.zip'),*mode],capture_output=True,text=True,
        env={**os.environ,'TEMP':str(tmp_path),'TMP':str(tmp_path)})
    assert result.returncode==0,result.stderr
    assert 'INFO' in result.stderr
    if '--json' in mode:
        assert json.loads(result.stdout)['pages']==1
    else:
        assert len(result.stdout.splitlines())==1 and 'pagine uniche=1' in result.stdout


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_receive_cli_validate_modes_do_not_write_history(tmp_path,monkeypatch,mode):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    root,_=setup_lot(tmp_path,'LOT')
    package=tmp_path/'review.zip';prepare_package(tmp_path,package)
    context=package_manifest(package)['pages'][0]
    p={k:context[k] for k in ('page_ref','revision','source_digest')}
    p.update(status='ok',observations=[])
    path=tmp_path/'observations.json'
    path.write_text(json.dumps(dict(schema='nursind.observations.v2',
        source={'type':'ai','model':'synthetic'},pages=[p])))
    cli=Path(__file__).resolve().parents[1]/'src/scripts/review.py'
    result=subprocess.run([sys.executable,str(cli),'receive',str(path),'--run',str(tmp_path),
        '--package',str(package),'--validate-only',*mode],capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    assert 'INFO' in result.stderr
    assert not (root/'integration/history.json').exists()
    if '--json' in mode:
        assert json.loads(result.stdout)['ingest'] is False
    else:
        assert len(result.stdout.splitlines())==1 and 'stato=success' in result.stdout
