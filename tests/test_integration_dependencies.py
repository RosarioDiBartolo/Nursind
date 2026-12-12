"""Exercise exported date aliases and dependencies across canonical batch boundaries."""
import csv
import json

import pytest

from core.integration.contract import native_references
from core.integration.service import snapshot, submit
from core.integration.validation import proposals
from core.pipeline.fingerprints import fingerprint
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation
from test_integration_cli import publish, proposal, batch


@pytest.mark.parametrize('dependency', ['target', 'native_row', 'proposal_id'])
@pytest.mark.parametrize('mode', ['together', 'parent_saved', 'duplicate_saved'])
@pytest.mark.parametrize('reverse', [False, True])
def test_exported_date_aliases_remain_materializable(tmp_path, dependency, mode, reverse):
    publish(tmp_path, known_date=False)
    layout = {'page_no': 1, 'width': 100, 'height': 200, 'rotation_ccw': 0,
              'words': [], 'lines': [{'line_id': 'line1', 'text': '12 GIO U14:00',
                                     'x0': 1, 'y0': 2, 'x1': 40, 'y1': 10}]}
    doc = tmp_path / 'documents/docs/card.json'
    doc.parent.mkdir(parents=True)
    doc.write_text(json.dumps({'layout': {'pages': [layout]}}))
    evidence = tmp_path / 'events/page_evidence.jsonl'
    raw = json.loads(evidence.read_text())
    raw['layout_revision'] = fingerprint(layout)
    evidence.write_text(json.dumps(raw) + '\n')
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    targets, rows = native_references(view)
    daily = proposal(view, 'date', bbox='[1,2,40,10]')
    gap = next(native for native, key in targets.items()
               if native.startswith('gap:') and key == daily['target'])
    row = next(native for native, key in rows.items()
               if 'date:' + key == daily['target'])
    duplicate = dict(daily, target=gap)
    period = proposal(view, 'period', date='2020-11', bbox='[1,2,40,10]')
    path = batch(tmp_path, [duplicate])
    duplicate_id = fingerprint(list(proposals(path))[0][1])
    parent = {'target': daily['target'], 'native_row': row, 'proposal_id': duplicate_id}[dependency]
    event = proposal(view, 'event', depends_on=parent, bbox='[1,2,40,10]')

    if mode != 'together':
        assert submit(tmp_path, batch(tmp_path, [period, daily]), ingest=True,
                      anchored_contract=True)['persisted'] == 2
    if mode == 'duplicate_saved':
        result = submit(tmp_path, batch(tmp_path, [duplicate]), ingest=True, anchored_contract=True)
        assert result['counts'] == {'DUPLICATE': 1}
        # A discarded proposal ID is deliberately not retained in history.
        if dependency == 'proposal_id':
            rejected = submit(tmp_path, batch(tmp_path, [event]), ingest=True, anchored_contract=True)
            assert rejected['counts'] == {'DEPENDENCY_REJECTED': 1}
            assert rejected['persisted'] == 0
            parent = snapshot(tmp_path)['history'][1]['proposal_id']
            event['depends_on'] = parent
        rows_to_submit = [event]
    else:
        rows_to_submit = ([period, daily] if mode == 'together' else []) + [duplicate, event]
    if reverse:
        rows_to_submit.reverse()
    path = batch(tmp_path, rows_to_submit)
    before = (tmp_path / 'integration/history.json').read_bytes() if mode != 'together' else None
    validated = submit(tmp_path, path, ingest=False, anchored_contract=True)
    if before is not None:
        assert (tmp_path / 'integration/history.json').read_bytes() == before
    result = submit(tmp_path, path, ingest=True, anchored_contract=True)
    assert result['counts'] == validated['counts']
    assert result['rejected'] == 0
    history = snapshot(tmp_path)['history']
    assert len(history) == 3
    assert all(item['status'] == 'active' for item in history)
    child, = [item for item in history if item['kind'] == 'event']
    expected = {daily['target']} | ({period['target']} if mode == 'together' else set())
    assert set(child['dependencies']) == expected
    merge_integrations(tmp_path)
    with (generation(tmp_path, 'effective') / 'events.csv').open() as stream:
        effective, = csv.DictReader(stream)
    assert effective['event_time_hhmm'] == '14:00'
    assert effective['event_kind'] == 'U'
    assert submit(tmp_path, path, ingest=True, anchored_contract=True)['persisted'] == 0


@pytest.mark.parametrize('day', ['2020-11-12', '2020-11-13'])
@pytest.mark.parametrize('separate', [False, True])
def test_row_date_parent_is_resolved_or_persisted(tmp_path, day, separate):
    # Legacy operator fixture; AI anchored graph coverage is above.
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    parent = dict(page_ref=view['page']['page_ref'], revision=view['revision'],
                  target='row-date:' + day, date=day, time='', direction='', bbox='')
    event = dict(parent, target='new-event:row-date:' + day + ':1',
                 time='14:00', direction='U', date='')
    if separate:
        result = submit(tmp_path, batch(tmp_path, [parent]), ingest=True, origin="manual_integration")
        assert result['counts'] == ({'REDUNDANT': 1} if day.endswith('12') else {'ACCEPTED': 1})
    path = batch(tmp_path, [event] if separate else [event, parent])
    validated = submit(tmp_path, path, ingest=False, origin="manual_integration")
    result = submit(tmp_path, path, ingest=True, origin="manual_integration")
    assert result['counts'] == validated['counts']
    assert result['rejected'] == 0
    history = snapshot(tmp_path)['history']
    assert all(item['status'] == 'active' for item in history)
    merge_integrations(tmp_path)
    with (generation(tmp_path, 'effective') / 'events.csv').open() as stream:
        events = list(csv.DictReader(stream))
    assert len(events) == 2
    assert any(e['event_ts'].startswith(day + ' 14:00') for e in events)
