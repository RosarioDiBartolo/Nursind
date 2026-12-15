import json
import subprocess
import sys
import time
import logging
from pathlib import Path

from core.semantic.gap_summary import summarize
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from test_semantic_pipeline import publish


def test_upgrade_only_active_preserves_history_and_filter(tmp_path, monkeypatch):
    from core.semantic import publication
    from core.semantic.downstream import current_filtered, filter_effective
    from core.semantic.source import adopt_existing, current_parsed, source_receipt
    from core.semantic.summary_recovery import recover

    root = tmp_path/'LOT'/'artifacts'
    publish(root)
    with monkeypatch.context() as legacy:
        legacy.setattr(publication, 'VERSION', 1)
        legacy.setattr(publication, 'write_summary',
                       lambda root, out, *args: (out/'gap_summary.json').write_text('{}'))
        publish_parsed(root)
        adopt_existing(root)
        merge_integrations(root)
        filter_effective(root)
    before = {p:p.read_bytes() for p in root.glob('*/generations/**/*') if p.is_file()}
    cleaned = (current_filtered(root)/'events.cleaned.csv').read_bytes()
    for stage in ('parsed','effective'):
        (root/stage/'gap_summary.json').write_text(json.dumps(dict(stage=stage, schema_version=2)))
    result, _ = recover(tmp_path)
    assert not result['errors']
    assert all(p.read_bytes() == value for p,value in before.items())
    assert source_receipt(root, current_parsed(root)).is_file()
    assert (current_filtered(root)/'events.cleaned.csv').read_bytes() == cleaned
    for stage in ('parsed','effective'):
        assert not (root/stage/'gap_summary.json').exists()
        folder = publication.generation(root, stage)
        summary = json.loads((folder/'gap_summary.json').read_bytes())
        assert summary['schema_version'] == 2 and summary['generation'] == folder.name
    assert merge_integrations(root)['generation'] == folder.name
    assert recover(tmp_path)[0] == result


def test_stalled_summary_reports_wait(tmp_path, monkeypatch, caplog):
    from core.semantic import summary_recovery as recovery
    from core.pipeline.progress import progress_operation

    def wait_for_input(*args):
        time.sleep(0.1)
        raise ValueError('input unavailable')

    monkeypatch.setattr(recovery, 'progress_operation',
                        lambda name: progress_operation(name, interval=0.01))
    monkeypatch.setattr(recovery, 'select_lots', wait_for_input)
    with caplog.at_level(logging.INFO):
        try:
            recovery.recover(tmp_path)
        except ValueError:
            pass
    assert 'heartbeat' in caplog.text and 'stato=failed' in caplog.text


def test_delivery_selects_only_open_critical_gaps():
    page = dict(page_record={'source_employee':'test'}, entities=[],
                integration_context={'targets':{'p':dict(kind='event', line='l',
                    evidence=dict(date='2024-01-01', time='10:00', direction='E'))}},
                gaps=[dict(gap_id='1', type='unresolved_event', integration_target='p', status='OPEN'),
                      dict(gap_id='2', type='unresolved_period', status='OPEN'),
                      dict(gap_id='3', type='unresolved_date', status='COVERED',
                           resolution_method='ai_row_date')])
    high_only = dict(page, gaps=[page['gaps'][1]])
    covered_only = dict(page, gaps=[dict(page['gaps'][0], status='COVERED',
                                         resolution_method='ai_row_date')])
    result = summarize([dict(document_id='d', pages=[page, page, high_only, covered_only]),
                        dict(document_id='high', pages=[high_only])],
                       failed={'failed': dict(employee='test', pages=[1])})
    assert result['delivery'] == dict(gaps=2, pages=2, documents=1, employees=1)
    assert result['delivery_files'] == {'d': dict(pages=[1, 2], counts={'critical': 2})}
    assert result['priorities']['high']['pages'] == 4
    assert result['priorities']['critical']['pages'] == 2
    assert result['resolution']['methods'] == {'ai_row_date':3}


def test_recovery_cli_only_writes_summaries(tmp_path):
    root = tmp_path/'LOT'/'artifacts'
    publish(root)
    publish_parsed(root)
    merge_integrations(root)
    before = {p:p.read_bytes() for p in root.rglob('*') if p.is_file()}

    def run(*options):
        command = Path(__file__).parents[1]/'src/scripts/rebuild_gap_summary.py'
        return subprocess.run([sys.executable, str(command), '--run', str(tmp_path), *options],
                              capture_output=True, timeout=90)

    for options in ([], ['--verbose'], ['--json']):
        proc = run(*options)
        assert proc.returncode == 0, proc.stderr[-1000:]
        assert b'INFO' in proc.stderr and b'stato=success' in proc.stderr
        if '--json' in options:
            data = json.loads(proc.stdout)
            assert data['comparison']['delta']['ready_events'] == 0
            assert data['effective']['coverage']['pages'] == 1
        else:
            assert len(proc.stdout.splitlines()) == 1 and b'gap_summary.json' in proc.stdout
    block = tmp_path/'gap_summary.json'
    saved = block.read_bytes()
    assert run('--lot','LOT').returncode == 0
    assert all(p.read_bytes() == value for p, value in before.items())
    assert {p for p in root.rglob('*') if p.is_file()} - before.keys() == set()
    (tmp_path/'missing').mkdir()
    (tmp_path/'missing'/'pipeline.json').write_text('{}')
    partial = run('--json')
    assert partial.returncode == 1 and 'missing' in json.loads(partial.stdout)['errors']
    assert b'stato=partial' in partial.stderr and block.read_bytes() == saved


def test_recover_corrupt_effective_summary_preserves_verified_artifacts(tmp_path):
    from core.semantic.downstream import current_filtered, filter_effective
    from core.semantic.publication import generation, manifest
    from core.semantic.summary_recovery import recover

    root = tmp_path / 'LOT' / 'artifacts'
    publish(root)
    publish_parsed(root)
    merge_integrations(root)
    filter_effective(root)
    old = generation(root, 'effective')
    expected = json.loads((old / 'gap_summary.json').read_bytes())
    original = {p.relative_to(old): p.read_bytes() for p in old.rglob('*')
                if p.is_file() and p.name not in ('gap_summary.json', '.complete.json')}
    receipt = (old / '.complete.json').read_bytes()
    cleaned = (current_filtered(root) / 'events.cleaned.csv').read_bytes()
    (old / 'gap_summary.json').write_text('{}', encoding='utf-8')

    result, _ = recover(tmp_path)
    assert not result['errors']
    new = generation(root, 'effective')
    assert new != old
    assert (old / '.complete.json').read_bytes() == receipt
    assert (old / 'gap_summary.json').read_text() == '{}'
    assert all((new / p).read_bytes() == data and (old / p).read_bytes() == data
               for p, data in original.items())
    repaired = json.loads((new / 'gap_summary.json').read_bytes())
    assert repaired['delivery'] == expected['delivery']
    assert repaired['gap_states'] == expected['gap_states']
    assert repaired['generation'] == new.name
    assert (current_filtered(root) / 'events.cleaned.csv').read_bytes() == cleaned
    assert manifest(root, 'filtered')['effective_generation'] == new.name
    assert recover(tmp_path)[0] == result


def test_recovery_rejects_corruption_beyond_summary(tmp_path):
    from core.semantic.publication import generation, manifest
    from core.semantic.summary_recovery import recover

    root = tmp_path / 'LOT' / 'artifacts'
    publish(root)
    publish_parsed(root)
    merge_integrations(root)
    old = generation(root, 'effective')
    pointer = manifest(root, 'effective')
    (old / 'gap_summary.json').write_text('{}', encoding='utf-8')
    events = old / 'events.csv'
    events.write_bytes(events.read_bytes() + b'\n')
    result, _ = recover(tmp_path)
    assert 'LOT' in result['errors']
    assert manifest(root, 'effective') == pointer
    assert (old / 'gap_summary.json').read_text() == '{}'
