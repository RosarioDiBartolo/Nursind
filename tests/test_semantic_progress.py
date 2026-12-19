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
    root = tmp_path / "LOT" / "artifacts"
    publish(root)
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    for name in ('parse_documents','merge_integrations','filter_events'):
        command = [sys.executable, str(scripts/(name+'.py')), '--run', str(tmp_path), '--lot', 'LOT']
        if name == 'parse_documents':
            command.append('--recover-publication')
        result = subprocess.run(command,
                                capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stderr
        stage = {'parse_documents':'parsed', 'merge_integrations':'effective',
                 'filter_events':'filtered'}[name]
        manifest = json.loads((root/stage/'run_manifest.json').read_text())
        assert manifest['generation'] in result.stdout
        assert 'manifest=' in result.stdout
        assert 'document_hashes' not in result.stdout
        assert len(result.stdout.splitlines()) == 1
        verbose = subprocess.run([*command, '--verbose'],
                                 capture_output=True, text=True, timeout=30)
        assert verbose.returncode == 0, verbose.stderr
        assert verbose.stdout == result.stdout
        machine = subprocess.run([*command, '--json'],
                                 capture_output=True, text=True, timeout=30)
        assert machine.returncode == 0, machine.stderr
        assert json.loads(machine.stdout) == {"lots": {"LOT": manifest}, "errors": {}}
        assert 'INFO' in machine.stderr
        assert 'INFO' in result.stderr
        assert 'stato=success' in result.stderr
        assert 'output=' in result.stderr
    result = subprocess.run([sys.executable, str(scripts/'merge_integrations.py'), '--run', str(tmp_path), '--lot', 'missing'],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert 'stato=failed' in result.stderr


def test_integration_export_and_validation_output(tmp_path):
    import csv
    from core.integration.validation import FIELDS
    root = tmp_path / 'LOT' / 'artifacts'
    publish(root)
    script = Path(__file__).resolve().parents[1] / 'src/scripts/review.py'
    def run(*args):
        return subprocess.run([sys.executable, str(script), *args],
                              capture_output=True, text=True, timeout=30)
    args = ('export', '--run', str(tmp_path), '--lot', 'LOT')
    result = run(*args)
    assert result.returncode == 0, result.stderr
    saved = root.parent/'artifacts.integration-export.json'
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
    args = ('validate', str(proposal), '--run', str(tmp_path), '--lot', 'LOT')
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
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'src/scripts'))
    import review
    result = dict(root=str(tmp_path), added=1, skipped=2, pages=3,
                  export_errors=[{'code':'source_missing', 'detail':'x'*1000}]*100)
    monkeypatch.setattr(review, 'generate', lambda *args, **kwargs: result)
    args = ['generate', '--run', str(tmp_path), '--lot', 'LOT']
    assert review.main(args) == 1
    summary = capsys.readouterr().out
    assert 'errori export=100' in summary
    assert len(summary) < 500
    assert review.main([*args, '--verbose']) == 1
    assert capsys.readouterr().out == summary
    assert review.main([*args, '--json']) == 1
    assert json.loads(capsys.readouterr().out) == result


def test_semantic_cli_all_lots_and_partial_failure(tmp_path):
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    for name in ('LATINA', 'group/VERONA'):
        publish(tmp_path / name / 'artifacts')
    def run(script, *args):
        return subprocess.run([sys.executable, str(scripts / script), '--run', str(tmp_path),
                               '--json', *args], capture_output=True, text=True, timeout=30)
    migrated = run('parse_documents.py', '--recover-publication')
    assert migrated.returncode == 0, migrated.stderr
    assert set(json.loads(migrated.stdout)['lots']) == {'LATINA', 'group/VERONA'}
    (tmp_path / 'group/VERONA/artifacts/parsed/run_manifest.json').unlink()
    merged = run('merge_integrations.py')
    assert merged.returncode == 1
    result = json.loads(merged.stdout)
    assert set(result['lots']) == {'LATINA'}
    assert set(result['errors']) == {'group/VERONA'}
    assert 'stato=partial' in merged.stderr
    assert run('filter_events.py', '--lot', 'LATINA').returncode == 0
    assert run('filter_events.py', '--lot', '../escape').returncode != 0


def test_configured_semantic_runner_and_output_scope(tmp_path):
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    lot = tmp_path / 'LATINA'
    root = lot / 'artifacts'
    publish(root)
    config = lot / 'pipeline.json'
    config.write_text(json.dumps({'pipeline': {'base_output_dir': 'artifacts'},
                                  'drive': {'root_id': 'test'}}))
    def run(script, *args):
        return subprocess.run([sys.executable, str(scripts / script), '--run', str(tmp_path),
                               '--lot', 'LATINA', *args], capture_output=True, text=True, timeout=30)
    assert run('parse_documents.py', '--recover-publication').returncode == 0
    result = run('run_pipeline.py', '--steps', 'merge_integrations,filter_events')
    assert result.returncode == 0, result.stderr
    assert (root / 'filtered/run_manifest.json').is_file()
    config.write_text(json.dumps({'pipeline': {'base_output_dir': '../wrong'},
                                  'drive': {'root_id': 'test'}}))
    result = run('run_pipeline.py', '--steps', 'merge_integrations', '--json')
    assert result.returncode == 1
    assert 'base_output_dir' in json.loads(result.stdout)['errors']['LATINA']
    assert not (tmp_path / 'wrong').exists()


def test_configured_lot_discovered_before_scan(tmp_path):
    from core.integration.review import select_lots
    lot = tmp_path / 'NEW'
    lot.mkdir()
    (lot / 'pipeline.json').write_text('{}')
    assert select_lots(tmp_path) == {'NEW': lot / 'artifacts'}
    assert select_lots(tmp_path, 'NEW') == {'NEW': lot / 'artifacts'}
    with pytest.raises(ValueError):
        select_lots(tmp_path, '../NEW')


def test_canonical_runner_multilot_plan_and_ranges(tmp_path):
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    for name in ('LATINA', 'group/VERONA'):
        lot = tmp_path / name
        lot.mkdir(parents=True)
        (lot / 'pipeline.json').write_text(json.dumps({
            'pipeline': {'base_output_dir': 'artifacts'},
            'drive': {'root_id': 'test'},
        }))
    args = [sys.executable, str(scripts/'run_pipeline.py'), '--run', str(tmp_path),
            '--lot', 'LATINA', 'group/VERONA', '--from', 'merge_integrations',
            '--through', 'enrich_shifts', '--skip', 'pair_events', '--dry-run', '--json']
    result = subprocess.run(args, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    lots = json.loads(result.stdout)['lots']
    assert set(lots) == {'LATINA', 'group/VERONA'}
    assert all(v['planned'] and v['steps'] == [
        'merge_integrations', 'filter_events', 'enrich_shifts'] for v in lots.values())
    assert not (tmp_path/'LATINA/artifacts').exists()
    assert not (tmp_path/'group/VERONA/artifacts').exists()
    invalid = subprocess.run([*args, '--lot', 'missing'], capture_output=True, text=True, timeout=30)
    assert invalid.returncode != 0
    assert not (tmp_path/'LATINA/artifacts').exists()


def test_semantic_step_selection_empty_range_does_not_run_all():
    from core.semantic.pipeline import select_steps, run
    assert select_steps(steps=['merge_integrations'], skip=['merge_integrations']) == []
    from types import SimpleNamespace
    result = run(SimpleNamespace(paths=SimpleNamespace(pipeline_root='unused')), [])
    assert result['steps'] == []


def test_delivery_run_uses_semantic_sources(monkeypatch, capsys, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'src/scripts'))
    import crea_consegna
    from types import SimpleNamespace
    group = SimpleNamespace(name='LOT', roots=[tmp_path/'LOT/artifacts'], rule='M P N')
    monkeypatch.setattr(crea_consegna, 'discover', lambda base: [group])
    calls = []
    def verify(groups, *, semantic=False):
        calls.append(semantic)
        return []
    monkeypatch.setattr(crea_consegna, 'prerequisites', verify)
    crea_consegna.main(['--run', str(tmp_path), '--verifica', '--json'])
    assert calls == [True]
    assert json.loads(capsys.readouterr().out)['semantic'] is True
    crea_consegna.main(['--blocco', str(tmp_path), '--verifica', '--json'])
    assert calls == [True, False]
    assert json.loads(capsys.readouterr().out)['semantic'] is False


def test_retirement_requires_sealed_verified_generations_and_preserves_legacy(tmp_path):
    from core.semantic.parse_runtime import recover_publication
    from core.semantic.merge import merge_integrations
    from core.semantic.downstream import filter_effective
    from core.semantic.retirement import check_retirement
    root = tmp_path / 'LOT' / 'artifacts'
    publish(root)
    recover_publication(root)
    merge_integrations(root)
    filter_effective(root)
    result = check_retirement(root)
    assert result['verified']
    assert any(item['path'] == str(root / 'events') for item in result['archive_candidates'])
    assert (root / 'events/events.csv').is_file()
    from core.semantic.source import current_parsed, source_receipt
    receipt = source_receipt(root, current_parsed(root))
    receipt.unlink()
    with pytest.raises(ValueError, match='adopt-existing'):
        check_retirement(root)


def test_resume_dry_plan_does_not_create_artifacts(tmp_path):
    scripts = Path(__file__).resolve().parents[1] / 'src/scripts'
    lot = tmp_path / 'LOT'
    lot.mkdir()
    (lot / 'pipeline.json').write_text(json.dumps({
        'pipeline': {'base_output_dir': 'artifacts'}, 'drive': {'root_id': 'test'}}))
    result = subprocess.run([sys.executable, str(scripts / 'run_pipeline.py'),
        '--run', str(tmp_path), '--resume', '--dry-run', '--json', '--through', 'parse_documents'],
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    plan = json.loads(result.stdout)['lots']['LOT']['plan']
    assert [item['step'] for item in plan] == ['scan', 'extract_documents', 'parse_documents']
    assert all(item['action'] == 'run' for item in plan)
    assert not (lot / 'artifacts').exists()


def test_review_status_keeps_batch_details_opt_in(monkeypatch, capsys, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'src/scripts'))
    import review
    result=dict(root=str(tmp_path),total=1,counts={'PENDING':1},batches=[{'name':'batch-sensitive-detail','state':'PENDING','pages':9}])
    monkeypatch.setattr(review,'status',lambda *a,**kw:result)
    args=['status','--run',str(tmp_path)]
    assert review.main(args)==0
    normal=capsys.readouterr().out
    assert 'PENDING=1' in normal and 'batch-sensitive-detail' not in normal
    assert review.main([*args,'--verbose'])==0 and capsys.readouterr().out==normal
    assert review.main([*args,'--json'])==0
    assert json.loads(capsys.readouterr().out)==result
