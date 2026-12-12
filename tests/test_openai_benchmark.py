"""Offline behavioral checks: no credentials, network or operational documents."""
import json
import logging
import subprocess
import sys
import time
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from core.integration.benchmark_input import benchmark_pages
from core.integration.benchmark_comparison import compare_previous
from core.integration.openai_benchmark import decode_response, run_benchmark
from core.integration.benchmark_notebook import build_notebook
from core.integration.openai_diagnostics import api_error, check_model_access


def response(rows=None, **extra):
    return {'status': 'completed', 'output': [{'type': 'message', 'content': [
        {'type': 'output_text', 'text': json.dumps({'observations': rows or []})}]}],
        'usage': {'input_tokens': 100, 'output_tokens': 10}, **extra}


def page():
    return dict(context={'page_ref': 'docs/test.json#p1', 'revision': 'rev',
                         'source_digest': 'original-document-digest'},
                pdf=b'%PDF synthetic', pdf_sha256='single-page-digest', batch='batch_test_1')


class Client:
    def __init__(self, raw=None, delay=0, fail=False):
        self.raw, self.calls, self.delay, self.fail = raw or response(), [], delay, fail
        self.responses = SimpleNamespace(create=self.create)

    def create(self, **kwargs):
        self.calls.append(kwargs)
        time.sleep(self.delay)
        if self.fail:
            raise TimeoutError('private exception text must not be logged')
        return SimpleNamespace(model_dump=lambda **_: self.raw)


@pytest.mark.parametrize('raw,status', [
    (response(), 'ok'),
    (response(status='incomplete'), 'truncated'),
    (response(status='failed'), 'error'),
    ({'status': 'completed', 'output': []}, 'error'),
    ({'status': 'completed', 'output': [{'content': [{'type': 'refusal'}]}]}, 'error'),
    (response([{'type': 'event', 'time': '08:06', 'point': [0.1, 0.2]}]), 'error'),
    (response([{'type': 'event', 'time': '08:06', 'date': '2020-01-02'}]), 'error'),
    (response([{'type': 'event', 'time': '99:06'}]), 'error'),
])
def test_technical_status_is_not_an_empty_page(raw, status):
    assert decode_response(raw) == (status, [])


def test_reads_only_pdf_and_reuses_complete_pages(tmp_path):
    client = Client(response([{'type': 'event', 'time': '08:06', 'direction': 'E', 'day': 2}]))
    result = run_benchmark([page()], tmp_path, client, run_id='test')
    assert result['counts']['succeeded'] == 1
    call = client.calls[0]
    assert call['store'] is False
    assert call['input'][0]['content'][0]['type'] == 'input_file'
    assert 'original-document-digest' not in json.dumps(call)
    payload = json.loads((tmp_path / 'observations.json').read_text())
    assert payload['source']['run_id'] == 'test'
    assert payload['pages'][0]['source_digest'] == 'original-document-digest'
    assert payload['pages'][0]['observations'][0]['time'] == '08:06'
    assert not list(tmp_path.rglob('history.json'))
    reused = run_benchmark([page()], tmp_path, client, run_id='test')
    assert len(client.calls) == 1
    assert reused['counts']['reused'] == 1
    with pytest.raises(ValueError, match='altro benchmark'):
        run_benchmark([page()], tmp_path, client, run_id='different')


def test_partial_failure_retry_and_stalled_logging(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    client = Client(delay=0.07, fail=True)
    result = run_benchmark([page(), {**page(), 'context': {**page()['context'],
        'page_ref': 'docs/test.json#p2'}}], tmp_path, client, run_id='test', heartbeat=0.02)
    assert result['status'] == 'partial'
    assert result['counts']['failed'] == 2
    assert 'heartbeat' in caplog.text and 'attesa API OpenAI' in caplog.text
    assert 'private exception text' not in caplog.text
    assert 'output=' in caplog.text
    client.fail = False
    result = run_benchmark([page()], tmp_path, client, run_id='test')
    assert result['counts']['failed'] == 1 and len(client.calls) == 2
    result = run_benchmark([page()], tmp_path, client, run_id='test', retry_failed=True)
    assert result['counts']['retried'] == 1 and result['counts']['succeeded'] == 1
    assert len(list(tmp_path.rglob('attempt-*.json'))) == 3


def test_interrupted_request_not_resent(tmp_path):
    client = Client()
    run_benchmark([page()], tmp_path, client, run_id='test')
    next(tmp_path.rglob('response.json')).unlink()
    result = run_benchmark([page()], tmp_path, client, run_id='test')
    assert len(client.calls) == 1
    assert result['counts']['failed'] == 1


def test_model_access_failure_is_diagnostic_and_sends_no_pdf():
    class NotFoundError(Exception):
        status_code = 404
        body = {'code': 'model_not_found', 'param': 'model', 'message': 'private text'}
        request_id = 'req_test'
    error = NotFoundError('private exception')
    client = Client()
    client.models = SimpleNamespace(retrieve=lambda _: (_ for _ in ()).throw(error))
    result = check_model_access(client)
    assert result['http_status'] == 404
    assert result['error_code'] == 'model_not_found'
    assert not client.calls
    assert 'private' not in json.dumps(api_error(error))


def test_fatal_api_error_stops_before_sending_other_pages(tmp_path):
    class BadRequestError(Exception):
        status_code = 400
        body = {'code': 'invalid_json_schema', 'param': 'text.format.schema'}
    calls = []
    def create(**kwargs):
        calls.append(kwargs)
        raise BadRequestError('private response body')
    client = SimpleNamespace(responses=SimpleNamespace(create=create))
    report = run_benchmark([page(), {**page(), 'context': {**page()['context'],
        'page_ref': 'docs/test.json#p2'}}], tmp_path, client, run_id='test')
    assert len(calls) == 1
    assert report['counts']['pending'] == 1
    assert report['pages'][0]['api_error']['error_code'] == 'invalid_json_schema'
    assert report['status'] == 'partial'


def test_manifest_identity_is_distinct_from_export_hash(tmp_path):
    path = tmp_path / 'batch_test_1.zip'
    with ZipFile(path, 'w') as archive:
        archive.writestr('manifest.json', json.dumps({'pages': [
            {**page()['context'], 'pdf': 'pages/page.pdf'}]}))
        archive.writestr('pages/page.pdf', b'original single-page PDF')
    pages = benchmark_pages([path])
    assert pages[0]['context']['source_digest'] == 'original-document-digest'
    assert len(pages[0]['pdf_sha256']) == 64
    with pytest.raises(ValueError, match='duplicata'):
        benchmark_pages([path, path])


def test_reference_csvs_are_not_complete_gold_and_require_same_revision(tmp_path):
    csv = tmp_path / 'previous.csv'
    csv.write_text('page_ref,revision,time,direction,date\n'
                   'docs/test.json#p1,rev,08:06,E,2020-01-02\n'
                   'docs/test.json#p2,old,08:06,E,2020-01-02\n')
    pages = [{'page_ref': f'docs/test.json#p{n}', 'revision': 'rev', 'status': 'ok',
              'observations': [{'time': '08:06', 'direction': 'E', 'day': 2}]} for n in (1, 2)]
    result = compare_previous({'pages': pages}, [csv], tmp_path / 'comparison.json')
    assert result['pages'][0]['matched'] == 1
    assert result['pages'][1]['comparable'] is False
    assert 'not_complete_ground_truth' in result['reference_kind']


def test_cpu_notebook_embedded_helpers_and_python_cells(tmp_path):
    path = tmp_path / 'benchmark.ipynb'
    build_notebook(path)
    notebook = json.loads(path.read_text())
    assert 'accelerator' not in notebook['metadata']
    scope = {}
    for cell in notebook['cells']:
        if cell['cell_type'] == 'code' and not cell['source'].startswith('%'):
            compile(cell['source'], '<notebook>', 'exec')
            if cell['source'].startswith('SOURCES ='):
                # Only evaluate the source mapping assignment, never Colab setup.
                exec(cell['source'].split('\nruntime =', 1)[0], scope)
    for name, source in scope['SOURCES'].items():
        compile(source, name, 'exec')


def test_embedded_bootstrap_works_with_preconfigured_notebook_logging(tmp_path):
    path = tmp_path / 'benchmark.ipynb'
    build_notebook(path)
    notebook = json.loads(path.read_text())
    bootstrap = notebook['cells'][3]['source'].replace(
        "Path('/content/nursind-openai-runtime')", f'Path({str(tmp_path / "runtime")!r})')
    script = ('from pathlib import Path\nimport sys, logging\n'
              'logging.basicConfig(level=logging.WARNING)\n' + bootstrap +
              '\nwith __import__("core.pipeline.progress", fromlist=["progress_operation"]).'
              'progress_operation("Embedded notebook smoke"):\n    pass\n')
    script_path = tmp_path / 'bootstrap_check.py'
    script_path.write_text(script, encoding='utf-8')
    result = subprocess.run([sys.executable, '-I', str(script_path)],
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert 'INFO Embedded notebook smoke' in result.stderr
    assert 'stato=success' in result.stderr
