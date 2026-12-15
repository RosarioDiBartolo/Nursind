"""Retention never deletes current publications, sources or integration input."""
from pathlib import Path
import os
import stat

import pytest

from core.drive.io_json import write_json
from core.pipeline.task_store import run_lease
from core.semantic import generation_cleanup as cleanup
from core.semantic.downstream import filter_effective
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation, manifest
from core.semantic.source import adopt_existing, parser_lock, source_receipt
from test_semantic_pipeline import publish


def prepared(root):
    publish(root)
    publish_parsed(root)
    adopt_existing(root)
    merge_integrations(root)
    filter_effective(root)
    return {stage: generation(root, stage) for stage in cleanup.STAGES}


def obsolete(root, stage):
    path = root / stage / 'generations' / ('f' * 64)
    path.mkdir()
    (path / 'old.csv').write_bytes(b'old')
    return path


def test_cleanup_plan_and_delete(tmp_path):
    active = prepared(tmp_path)
    old = [obsolete(tmp_path, stage) for stage in cleanup.STAGES]
    old_source = tmp_path / 'parsed/sources' / ('f' * 64 + '.json')
    old_source.write_bytes(b'old')
    integration = tmp_path / 'integration/history.json'
    integration.parent.mkdir(exist_ok=True)
    integration.write_text('[]')
    unknown = tmp_path / 'parsed/generations/keep-me'
    unknown.mkdir()
    before = {p: p.read_bytes() for folder in active.values() for p in folder.rglob('*') if p.is_file()}
    receipt = source_receipt(tmp_path, manifest(tmp_path, 'parsed'))
    before[receipt] = receipt.read_bytes()
    plan = cleanup.cleanup_lot(tmp_path, dry_run=True)
    assert len(plan['candidates']) == 4 and plan['planned_bytes'] == 12
    assert all(p.exists() for p in old + [old_source])
    result = cleanup.cleanup_lot(tmp_path)
    assert len(result['removed']) == 4 and result['removed_bytes'] == 12
    assert not any(p.exists() for p in old + [old_source])
    assert unknown.is_dir() and integration.read_text() == '[]'
    assert all(p.read_bytes() == value for p, value in before.items())
    assert not cleanup.cleanup_lot(tmp_path)['candidates']


def test_corrupt_active_fails_closed(tmp_path):
    active = prepared(tmp_path)
    old = obsolete(tmp_path, 'parsed')
    (active['effective'] / 'events.csv').write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='Corrupt'):
        cleanup.cleanup_lot(tmp_path)
    assert old.is_dir()


def test_pending_and_busy_fail_closed(tmp_path):
    prepared(tmp_path)
    old = obsolete(tmp_path, 'parsed')
    with run_lease(parser_lock(tmp_path)):
        with pytest.raises(RuntimeError):
            cleanup.cleanup_lot(tmp_path)
    write_json(str(tmp_path / 'parsed/.parse-pending.json'), {'phase': 'ready'})
    with pytest.raises(ValueError, match='pendente'):
        cleanup.cleanup_lot(tmp_path)
    assert old.is_dir()


def test_missing_manifest_fails_closed(tmp_path):
    prepared(tmp_path)
    old = obsolete(tmp_path, 'filtered')
    (tmp_path / 'filtered/run_manifest.json').unlink()
    with pytest.raises(ValueError, match='Manifest filtered mancante'):
        cleanup.cleanup_lot(tmp_path)
    assert old.is_dir()


@pytest.mark.parametrize('refresh_merge', [False, True])
def test_stale_downstream_does_not_block_cleanup(tmp_path, refresh_merge):
    from core.semantic.downstream import current_filtered
    from test_stale_reconciliation import reparse
    previous = prepared(tmp_path)
    old_source = source_receipt(tmp_path, manifest(tmp_path, 'parsed'))
    reparse(tmp_path, 'context')
    adopt_existing(tmp_path)
    if refresh_merge:
        merge_integrations(tmp_path)
    active = {stage: generation(tmp_path, stage) for stage in cleanup.STAGES}
    before = {p: p.read_bytes() for stage in cleanup.STAGES
              for p in (tmp_path / stage / 'run_manifest.json',)}
    with pytest.raises(ValueError, match='stale'):
        current_filtered(tmp_path)
    result = cleanup.cleanup_lot(tmp_path)
    assert result['stale_stages'] == (['filtered'] if refresh_merge else ['effective'])
    assert not previous['parsed'].exists() and not old_source.exists()
    assert previous['effective'].exists() != refresh_merge
    assert all(p.is_dir() for p in active.values())
    assert all(p.read_bytes() == value for p, value in before.items())
    with pytest.raises(ValueError, match='stale'):
        current_filtered(tmp_path)
    merge_integrations(tmp_path)
    filter_effective(tmp_path)
    assert current_filtered(tmp_path).is_dir()
    assert cleanup.cleanup_lot(tmp_path)['stale_stages'] == []


def test_tampered_parent_reference_still_blocks_cleanup(tmp_path):
    prepared(tmp_path)
    old = obsolete(tmp_path, 'parsed')
    info = manifest(tmp_path, 'effective')
    info['parsed_generation'] = 'f' * 64
    write_json(str(tmp_path / 'effective/run_manifest.json'), info)
    with pytest.raises(ValueError, match='Identità effective non valida'):
        cleanup.cleanup_lot(tmp_path)
    assert old.is_dir()


def test_partial_removal_is_retryable(tmp_path, monkeypatch):
    prepared(tmp_path)
    old = obsolete(tmp_path, 'effective')
    (old / '.complete.json').write_text('{}')
    docs = old / 'docs'
    docs.mkdir()
    (docs / 'doc.json').write_bytes(b'data')
    original = Path.rmdir

    def denied(path):
        if path in (old, docs):
            raise PermissionError('busy')
        return original(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, 'rmdir', denied)
        patch.setattr(cleanup.time, 'sleep', lambda _: None)
        result = cleanup.cleanup_lot(tmp_path)
    assert len(result['deferred']) == 1
    assert result['removed_bytes'] == 9
    assert old.is_dir() and docs.is_dir()
    assert not any(p.is_file() for p in old.rglob('*'))
    assert cleanup.cleanup_lot(tmp_path)['removed']


def test_transient_directory_denial_is_retried(tmp_path, monkeypatch):
    prepared(tmp_path)
    old = obsolete(tmp_path, 'effective')
    original = Path.rmdir
    attempts = []

    def denied_once(path):
        if path == old:
            attempts.append(path)
            if len(attempts) == 1:
                raise PermissionError('busy')
        return original(path)

    monkeypatch.setattr(Path, 'rmdir', denied_once)
    monkeypatch.setattr(cleanup.time, 'sleep', lambda _: None)
    result = cleanup.cleanup_lot(tmp_path)
    assert len(attempts) == 2
    assert result['removed_bytes'] == 3 and not result['deferred']
    assert not old.exists()


def test_cli_post_run_preserves_pipeline_result_on_cleanup_failure(tmp_path, monkeypatch, capsys):
    import json
    from types import SimpleNamespace
    from core.semantic import cli
    args = SimpleNamespace(run=tmp_path, lot=None, json=True, cleanup_generations=True)
    monkeypatch.setattr(cli, 'select_lots', lambda *args: {'L': tmp_path})
    def fail(root):
        raise ValueError('cleanup blocked')
    monkeypatch.setattr(cleanup, 'cleanup_lot', fail)
    assert cli.run_lots(args, lambda root: {'steps': ['filter_events']}) == 1
    result = json.loads(capsys.readouterr().out)
    assert result['lots']['L']['steps'] == ['filter_events']
    assert result['errors'] == {}
    assert result['cleanup_errors'] == {'L': 'cleanup blocked'}


def test_windows_readonly_directory_attribute_is_cleared(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    path = Mock()
    mode = stat.S_IFDIR | stat.S_IREAD
    path.lstat.return_value = SimpleNamespace(
        st_mode=mode, st_file_attributes=stat.FILE_ATTRIBUTE_READONLY)
    cleanup._remove_directory(path)
    path.chmod.assert_called_once_with(mode | stat.S_IWRITE)
    path.rmdir.assert_called_once_with()


def test_directory_reparse_point_is_never_modified():
    from types import SimpleNamespace
    from unittest.mock import Mock
    path = Mock()
    path.lstat.return_value = SimpleNamespace(
        st_mode=stat.S_IFDIR | stat.S_IREAD,
        st_file_attributes=stat.FILE_ATTRIBUTE_READONLY | stat.FILE_ATTRIBUTE_REPARSE_POINT)
    with pytest.raises(ValueError, match='Unsafe cleanup directory'):
        cleanup._remove_directory(path)
    path.chmod.assert_not_called()
    path.rmdir.assert_not_called()


@pytest.mark.skipif(os.name != 'nt', reason='Windows ReadOnly directory attribute')
def test_cleanup_removes_readonly_windows_directories(tmp_path):
    active = prepared(tmp_path)
    old = obsolete(tmp_path, 'effective')
    docs = old / 'docs'
    docs.mkdir()
    (docs / 'doc.json').write_bytes(b'data')
    active_dir = active['effective'] / 'docs'
    paths = (docs, old, active_dir)
    try:
        for path in paths:
            path.chmod(stat.S_IREAD)
            assert path.stat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY
        preview = cleanup.cleanup_lot(tmp_path, dry_run=True)
        assert preview['candidates']
        assert all(p.stat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY for p in paths)
        result = cleanup.cleanup_lot(tmp_path)
        assert not result['deferred'] and not old.exists()
        assert result['removed_bytes'] == 7
        assert active_dir.stat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY
    finally:
        for path in paths:
            if path.exists():
                path.chmod(stat.S_IWRITE)
