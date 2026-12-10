import json
import logging
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation
from test_semantic_pipeline import publish


def test_heartbeat_during_stalled_item_and_final_count(caplog):
    seen = threading.Event()
    class Observer(logging.Handler):
        def emit(self, record):
            if 'heartbeat' in record.getMessage():
                seen.set()
    logger = logging.getLogger('core.pipeline.progress')
    handler = Observer()
    logger.addHandler(handler)
    try:
        with caplog.at_level(logging.INFO):
            for _ in track_progress([1, 2], total=2, stage='slow', interval=.01):
                assert seen.wait(1)
    finally:
        logger.removeHandler(handler)
    assert '0/2 (0%)' in caplog.text
    assert 'nessun elemento completato' in caplog.text
    assert '2/2 (100%)' in caplog.text
    assert 'stato=success' in caplog.text


def test_failure_partial_cancel_and_nested_status(caplog):
    with caplog.at_level(logging.INFO):
        with progress_operation('outer'):
            with progress_operation('inner') as op:
                op.finish(status='partial', details='errori=2')
        with pytest.raises(ValueError):
            with progress_operation('failure'):
                raise ValueError('sensitive raw data')
        with pytest.raises(KeyboardInterrupt):
            with progress_operation('cancel'):
                raise KeyboardInterrupt
    assert 'outer | fine | stato=partial' in caplog.text
    assert 'failure | fine | stato=failed' in caplog.text
    assert 'cancel | fine | stato=cancelled' in caplog.text
    assert 'sensitive raw data' not in caplog.text
    assert not any(t.name == 'nursind-progress' for t in threading.enumerate())


def test_cli_summary_and_opt_in_json(tmp_path):
    publish(tmp_path)
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    for name in ('migrate_semantic','merge_integrations','filter_effective'):
        result = subprocess.run([sys.executable, str(scripts/(name+'.py')), '--artifacts', str(tmp_path)],
                                capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stderr
        stage = {'migrate_semantic':'parsed', 'merge_integrations':'effective',
                 'filter_effective':'filtered'}[name]
        manifest = json.loads((tmp_path/stage/'run_manifest.json').read_text())
        assert manifest['generation'] in result.stdout
        assert 'manifest=' in result.stdout
        assert 'document_hashes' not in result.stdout
        assert len(result.stdout.splitlines()) == 1
        verbose = subprocess.run([sys.executable, str(scripts/(name+'.py')), '--artifacts', str(tmp_path), '--verbose'],
                                 capture_output=True, text=True, timeout=30)
        assert verbose.returncode == 0, verbose.stderr
        assert verbose.stdout == result.stdout
        machine = subprocess.run([sys.executable, str(scripts/(name+'.py')), '--artifacts', str(tmp_path), '--json'],
                                 capture_output=True, text=True, timeout=30)
        assert machine.returncode == 0, machine.stderr
        assert json.loads(machine.stdout) == manifest
        assert 'INFO' in machine.stderr
        assert 'INFO' in result.stderr
        assert 'stato=success' in result.stderr
        assert 'output=' in result.stderr
    result = subprocess.run([sys.executable, str(scripts/'merge_integrations.py'), '--artifacts', str(tmp_path/'missing')],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert 'stato=failed' in result.stderr


def test_integration_export_and_validation_output(tmp_path):
    import csv
    from core.integration.validation import FIELDS
    root = tmp_path / 'artifacts'
    publish(root)
    script = Path(__file__).resolve().parents[1] / 'src/scripts/integration.py'
    def run(*args):
        return subprocess.run([sys.executable, str(script), *args],
                              capture_output=True, text=True, timeout=30)
    args = ('export', '--artifacts', str(root))
    result = run(*args)
    assert result.returncode == 0, result.stderr
    saved = tmp_path/'artifacts.integration-export.json'
    assert str(saved) in result.stdout
    assert len(result.stdout.splitlines()) == 1
    full = run(*args, '--json')
    assert full.returncode == 0, full.stderr
    assert json.loads(full.stdout) == json.loads(saved.read_text())
    assert 'INFO' in full.stderr
    proposal = tmp_path/'proposals.csv'
    with proposal.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, FIELDS)
        writer.writeheader()
        writer.writerow(dict(page_ref='missing', target='invalid', revision='missing'))
    args = ('validate', str(proposal), '--artifacts', str(root))
    result = run(*args)
    assert result.returncode == 0, result.stderr
    assert 'rifiutate=1' in result.stdout
    assert 'results' not in result.stdout
    assert 'stato=partial' in result.stderr
    full = run(*args, '--strict', '--json')
    assert full.returncode == 1
    assert json.loads(full.stdout)['blocked']
    assert 'stato=failed' in full.stderr
    assert (proposal.with_suffix('.report')/'report.json').is_file()


def test_review_cli_does_not_dump_error_records(monkeypatch, capsys, tmp_path):
    from core.integration import review
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'src/scripts'))
    from integration import main
    result = dict(review=str(tmp_path/'review'), added=1, skipped=2, total_pages=3,
                  errors=[{'code':'source_missing', 'detail':'x'*1000}]*100)
    monkeypatch.setattr(review, 'create_review', lambda *args, **kwargs: result)
    args = ['create-review', '--run', str(tmp_path), '--lot', 'LOT']
    assert main(args) is None
    summary = capsys.readouterr().out
    assert 'errori=100' in summary and 'manifest.json' in summary
    assert len(summary) < 500
    assert main([*args, '--verbose']) is None
    assert capsys.readouterr().out == summary
    assert main([*args, '--json']) is None
    assert json.loads(capsys.readouterr().out) == result
