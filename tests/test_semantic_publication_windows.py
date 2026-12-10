"""Regression tests for direct-file generation publication on Windows."""
from pathlib import Path
import json

import pytest
from core.pipeline.task_store import run_lease
from core.semantic import generation_storage as storage
from core.semantic import publication
from core.semantic.downstream import filter_effective
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from test_semantic_pipeline import publish as legacy_publish


def test_all_semantic_stages_without_directory_rename(tmp_path, monkeypatch):
    legacy_publish(tmp_path)
    original = Path.rename

    def windows_denied(path, target):
        if path.is_dir():
            raise PermissionError(5, 'simulated Windows directory access denied')
        return original(path, target)

    monkeypatch.setattr(Path, 'rename', windows_denied)
    monkeypatch.chdir(tmp_path.parent)
    root = Path(tmp_path.name)  # exercise the relative path in the reported traceback
    for stage, action in [('parsed', publish_parsed), ('effective', merge_integrations),
                          ('filtered', filter_effective)]:
        info = action(root)
        folder = publication.generation(root, stage, info)
        assert (folder / storage.RECEIPT).is_file()
        assert action(root) == info
    assert not list((root / 'filtered/generations').rglob('events.csv'))
    assert (publication.generation(root, 'parsed') / 'events.csv').read_bytes() == (root / 'events/events.csv').read_bytes()


def test_retry_unpublished_directory_after_failed_write(tmp_path, monkeypatch):
    legacy_publish(tmp_path)
    publish_parsed(tmp_path)
    old = publication.manifest(tmp_path, 'parsed')
    old_path = publication.generation(tmp_path, 'parsed')
    docs = list(publication.read_documents(tmp_path, 'parsed'))
    original = publication.write_rows_csv

    def fail(*args, **kwargs):
        raise PermissionError(5, 'simulated Windows access denied')

    monkeypatch.setattr(publication, 'write_rows_csv', fail)
    with pytest.raises(PermissionError):
        publication.publish(tmp_path, 'parsed', docs, {'test': 'retry'})
    assert publication.manifest(tmp_path, 'parsed') == old
    incomplete, = [p for p in (tmp_path / 'parsed/generations').iterdir() if p != old_path]
    assert not (incomplete / storage.RECEIPT).exists()
    monkeypatch.setattr(publication, 'write_rows_csv', original)
    info = publication.publish(tmp_path, 'parsed', docs, {'test': 'retry'})
    assert publication.generation(tmp_path, 'parsed', info) == incomplete
    assert (incomplete / storage.RECEIPT).is_file()
    assert list(publication.read_documents(tmp_path, 'parsed')) == docs
    assert (old_path / 'events.csv').is_file()


def test_retry_manifest_switch_does_not_rewrite_completed_generation(tmp_path, monkeypatch):
    legacy_publish(tmp_path)
    publish_parsed(tmp_path)
    old = publication.manifest(tmp_path, 'parsed')
    docs = list(publication.read_documents(tmp_path, 'parsed'))
    original = storage.write_json

    def fail_pointer(path, value):
        if Path(path).name == 'run_manifest.json':
            raise PermissionError(5, 'simulated Windows access denied')
        return original(path, value)

    monkeypatch.setattr(storage, 'write_json', fail_pointer)
    with pytest.raises(PermissionError):
        publication.publish(tmp_path, 'parsed', docs, {'test': 'pointer'})
    assert publication.manifest(tmp_path, 'parsed') == old
    complete, = [p for p in (tmp_path / 'parsed/generations').iterdir() if p.name != old['generation']]
    assert (complete / storage.RECEIPT).is_file()
    monkeypatch.setattr(storage, 'write_json', original)

    def no_rebuild(*args, **kwargs):
        pytest.fail('A completed generation must not be rewritten')

    monkeypatch.setattr(publication, 'write_rows_csv', no_rebuild)
    info = publication.publish(tmp_path, 'parsed', docs, {'test': 'pointer'})
    assert info['generation'] == complete.name
    (complete / 'events.csv').write_text('corrupted', encoding='utf-8')
    with pytest.raises(ValueError, match='Corrupt completed'):
        publication.publish(tmp_path, 'parsed', docs, {'test': 'pointer'})


def test_publication_lock_and_missing_dependency(tmp_path):
    legacy_publish(tmp_path)
    with run_lease(tmp_path / 'parsed/.generation-writer.lock'):
        with pytest.raises(RuntimeError, match='Another extraction coordinator'):
            publish_parsed(tmp_path)
    assert not (tmp_path / 'parsed/run_manifest.json').exists()
    with pytest.raises(FileNotFoundError, match='migrate_semantic.py'):
        merge_integrations(tmp_path)
    with pytest.raises(FileNotFoundError, match='merge_integrations.py'):
        filter_effective(tmp_path)
    publish_parsed(tmp_path)


def test_old_manifest_stays_readable(tmp_path):
    legacy_publish(tmp_path)
    current = publish_parsed(tmp_path)
    folder = publication.generation(tmp_path, 'parsed')
    (folder / storage.RECEIPT).unlink()
    current.pop('publication_protocol')
    (tmp_path / 'parsed/run_manifest.json').write_text(json.dumps(current), encoding='utf-8')
    assert list(publication.read_documents(tmp_path, 'parsed'))


def test_filter_failure_does_not_publish_partial_outputs(tmp_path, monkeypatch):
    from core.semantic import downstream
    legacy_publish(tmp_path)
    publish_parsed(tmp_path)
    merge_integrations(tmp_path)
    original = downstream.build_filter_midnight_events_from_dir

    def fail(**kwargs):
        output = Path(kwargs['output_dir'])
        (output / 'events.cleaned.csv').write_text('incomplete')
        raise PermissionError(5, 'simulated Windows access denied')

    monkeypatch.setattr(downstream, 'build_filter_midnight_events_from_dir', fail)
    with pytest.raises(PermissionError):
        filter_effective(tmp_path)
    assert not (tmp_path / 'filtered/run_manifest.json').exists()
    unfinished, = (tmp_path / 'filtered/generations').iterdir()
    assert not (unfinished / storage.RECEIPT).exists()
    monkeypatch.setattr(downstream, 'build_filter_midnight_events_from_dir', original)
    info = filter_effective(tmp_path)
    assert unfinished.name == info['generation']
    assert (unfinished / storage.RECEIPT).exists()
    assert b'incomplete' not in (unfinished / 'events.cleaned.csv').read_bytes()
