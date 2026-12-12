"""Consumers reject readable but altered immutable generation artifacts."""
import pytest

from core.semantic.delivery import delivery_sources
from core.semantic.downstream import filter_effective
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation
from test_semantic_pipeline import publish


@pytest.mark.parametrize('stage,name', [
    ('parsed', 'events.csv'), ('effective', 'events.csv'),
    ('filtered', 'events.cleaned.csv'), ('filtered', 'filter_report.json'),
])
def test_delivery_rejects_modified_artifact(tmp_path, stage, name):
    publish(tmp_path)
    publish_parsed(tmp_path)
    merge_integrations(tmp_path)
    filter_effective(tmp_path)
    assert delivery_sources(tmp_path)
    path = generation(tmp_path, stage) / name
    path.write_bytes(path.read_bytes() + b'\n')
    with pytest.raises(ValueError, match='Corrupt'):
        delivery_sources(tmp_path)


def test_filter_rejects_modified_effective_input(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    merge_integrations(tmp_path)
    path = generation(tmp_path, 'effective') / 'events.csv'
    path.write_bytes(path.read_bytes() + b'\n')
    with pytest.raises(ValueError, match='Corrupt'):
        filter_effective(tmp_path)
    assert not (tmp_path / 'filtered/run_manifest.json').exists()


@pytest.mark.parametrize('reverse', [False, True])
def test_duplicate_parent_keeps_child_materializable(tmp_path, reverse):
    from core.integration.service import snapshot, submit
    from core.integration.validation import proposals
    from core.pipeline.fingerprints import fingerprint
    from test_integration_cli import publish as legacy_publish, proposal, batch

    # This graph fixture has no verified geometry; it models an operator submission.
    legacy_publish(tmp_path, known_date=False)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    period = proposal(view, 'period', date='2020-11')
    daily = proposal(view, 'date', depends_on=period['target'])
    duplicate = dict(daily, bbox='[1,2,3,4]')
    path = batch(tmp_path, [duplicate])
    duplicate_id = fingerprint(list(proposals(path))[0][1])
    event = proposal(view, 'event', depends_on=duplicate_id)
    rows = [period, daily, duplicate, event]
    path = batch(tmp_path, list(reversed(rows)) if reverse else rows)
    validated = submit(tmp_path, path, ingest=False, origin="manual_integration")
    ingested = submit(tmp_path, path, ingest=True, origin="manual_integration")
    assert validated['counts'] == ingested['counts'] == {'ACCEPTED': 3, 'DUPLICATE': 1}
    assert ingested['persisted'] == 3
    assert all(item['status'] == 'active' for item in snapshot(tmp_path)['history'])
    merge_integrations(tmp_path)
    import csv
    with (generation(tmp_path, 'effective') / 'events.csv').open() as stream:
        events = list(csv.DictReader(stream))
    assert len(events) == 1
    assert events[0]['event_time_hhmm'] == '14:00'
