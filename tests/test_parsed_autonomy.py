"""Canonical parsed data remain usable without the V1 event publication."""
import csv
import shutil
from types import SimpleNamespace

import pytest

from core.integration.service import snapshot, submit
from core.integration.validation import FIELDS
from core.semantic.downstream import filter_effective
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.parse_runtime import parse_config, recover_publication, RAW_FILES
from core.semantic.source import adopt_existing, current_parsed, pending_path, parser_work
from core.semantic.publication import read_documents
from test_semantic_pipeline import publish, REF, DAY


def test_adoption_preserves_generations_and_history(tmp_path):
    publish(tmp_path)
    parsed = publish_parsed(tmp_path)
    before = snapshot(tmp_path)
    view, = before['pages']
    target = next(k for k, v in view['targets'].items() if v['kind'] == 'event')
    csv_path = tmp_path / 'integration.csv'
    with csv_path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, FIELDS)
        writer.writeheader()
        writer.writerow(dict(page_ref=REF, revision=view['revision'], target=target,
                             date=DAY, time='14:00', direction='U'))
    assert submit(tmp_path, csv_path, ingest=True)['persisted'] == 1
    effective = merge_integrations(tmp_path)
    filtered = filter_effective(tmp_path)
    accepted = (tmp_path / 'integration/history.json').read_bytes()
    snapshot_before = snapshot(tmp_path)
    assert adopt_existing(tmp_path) == parsed
    shutil.rmtree(tmp_path / 'events')
    assert current_parsed(tmp_path) == parsed
    assert adopt_existing(tmp_path) == parsed
    assert merge_integrations(tmp_path) == effective
    assert filter_effective(tmp_path) == filtered
    assert snapshot(tmp_path) == snapshot_before
    assert (tmp_path / 'integration/history.json').read_bytes() == accepted
    assert not (tmp_path / 'events').exists()


def test_adoption_rejects_stale_parser_source(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    publish(tmp_path, resolved=True)
    with pytest.raises(ValueError, match='stale'):
        adopt_existing(tmp_path)
    assert not (tmp_path / 'parsed/sources').exists()


def test_private_parse_recovery_never_publishes_to_events(tmp_path, monkeypatch):
    from core.pipeline import steps
    from core.semantic import parse_runtime
    fixture = tmp_path / 'fixture'
    root = tmp_path / 'lot'
    publish(fixture)
    shutil.copytree(fixture / 'documents', root / 'documents')
    config = SimpleNamespace(paths=SimpleNamespace(pipeline_root=root), step=lambda _: {})
    def extract(config, verbose, *, output_dir):
        output_dir.mkdir(parents=True, exist_ok=True)
        for name in RAW_FILES:
            shutil.copyfile(fixture / 'events' / name, output_dir / name)
        return {'stats': {'events_extracted': 1}}
    monkeypatch.setattr(steps, 'run_extract_events_step', extract)
    original = parse_runtime.publish_from_directory
    def fail(*args):
        raise PermissionError('simulated interrupted canonical publication')
    monkeypatch.setattr(parse_runtime, 'publish_from_directory', fail)
    with pytest.raises(PermissionError):
        parse_config(config, False)
    assert pending_path(root).is_file()
    with pytest.raises(ValueError, match='pending'):
        current_parsed(root)
    monkeypatch.setattr(parse_runtime, 'publish_from_directory', original)
    info = recover_publication(root)
    assert current_parsed(root) == info
    assert not pending_path(root).exists()
    assert not any((parser_work(root) / name).exists() for name in RAW_FILES)
    assert not (root / 'events').exists()
    page = next(read_documents(root, 'parsed'))['pages'][0]
    assert page['diagnostics']['punches']
    assert merge_integrations(root)
    assert filter_effective(root)
