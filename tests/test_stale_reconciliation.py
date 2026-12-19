"""Documentary positions survive only the source and coordinate system they bind."""
import csv
import json

import pytest

from core.integration.service import snapshot, submit
from core.pipeline.fingerprints import fingerprint
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation, read_documents
from test_distributed_review import write_csv
from test_semantic_pipeline import publish, REF


def reparse(root, change):
    doc_path = root / 'documents/docs/card.json'
    doc = json.loads(doc_path.read_text())
    evidence_path = root / 'events/page_evidence.jsonl'
    evidence = json.loads(evidence_path.read_text())
    if change in {'layout', 'unsealed'}:
        doc['layout']['pages'][0]['words'][2]['x0'] += 3
        if change == 'layout':
            evidence['layout_revision'] = fingerprint(doc['layout']['pages'][0])
    elif change == 'context':
        evidence['punches'][0]['reason'] = 'updated OCR diagnostics'
    elif change == 'pdf':
        doc['extraction']['source_sha256'] = 'different-pdf-digest'
    elif change == 'unknown_pdf':
        doc['extraction'].pop('source_sha256')
    doc_path.write_text(json.dumps(doc))
    evidence_path.write_text(json.dumps(evidence) + '\n')
    return publish_parsed(root)


@pytest.mark.parametrize('space', ['pdf_rendered_normalized_top_left',
                                  'upright_layout_normalized_top_left'])
@pytest.mark.parametrize('change', ['layout', 'context', 'pdf', 'unsealed', 'unknown_pdf'])
def test_observation_reconciliation_keeps_pdf_and_layout_independent(tmp_path, space, change):
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    path = tmp_path / 'observation.json'
    raw = {'page_ref': REF, 'revision': view['revision'], 'time': '14:00', 'direction': 'U',
           'spatial_anchor': {'coordinate_space': space, 'bbox': [.5, .1, .7, .125]}}
    path.write_text(json.dumps({'schema': 'nursind.observations.v1', 'observations': [raw]}))
    assert submit(tmp_path, path, ingest=True)['persisted'] == 1
    history_before = (tmp_path / 'integration/history.json').read_bytes()
    reparse(tmp_path, change)
    item, = snapshot(tmp_path)['observations']
    valid = change == 'context' or (space.startswith('pdf_') and change in {'layout', 'unsealed'})
    assert item['status'] == ('pending' if valid else 'conflicting')
    assert item['spatial_status'] == ('VALID' if valid else {
        'layout': 'LAYOUT_CHANGED', 'unsealed': 'LAYOUT_UNAVAILABLE',
        'pdf': 'SOURCE_CHANGED', 'unknown_pdf': 'SOURCE_UNVERIFIED'}[change])
    if change in {'layout', 'context'}:
        assert item['semantic_status'] == 'review_required'
    merge_integrations(tmp_path)
    page = next(read_documents(tmp_path, 'effective'))['pages'][0]
    observed = page['observations'][0]
    assert observed['status'] == item['status']
    assert observed['time'] == raw['time'] and observed['direction'] == raw['direction']
    if valid:
        state = 'REVIEW_COORDINATES' if space.startswith('pdf_') else 'REVIEW_CONTEXT'
        assert observed['reconciliation'] == {'state': state, 'candidate_ids': []}
    else:
        assert observed['reconciliation']['state'] == 'STALE'
    assert (tmp_path / 'integration/history.json').read_bytes() == history_before
    assert (generation(tmp_path, 'effective') / 'events.csv').read_bytes() == (
        generation(tmp_path, 'parsed') / 'events.csv').read_bytes()


@pytest.mark.parametrize('change,expected', [('layout', 'conflicting'), ('unsealed', 'conflicting'),
                                          ('context', 'active'), ('pdf', 'conflicting')])
def test_synthetic_target_does_not_authorize_an_obsolete_position(tmp_path, change, expected):
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    parent = {'page_ref': REF, 'revision': view['revision'], 'target': 'row-date:2020-11-13',
              'date': '2020-11-13', 'time': '', 'direction': '', 'bbox': '[1,30,10,40]'}
    event = dict(parent, target='new-event:row-date:2020-11-13:1',
                 date='', time='08:00', direction='E', bbox='[20,30,40,40]')
    path = tmp_path / 'addition.csv'
    write_csv(path, [parent, event])
    assert submit(tmp_path, path, ingest=True)['persisted'] == 2
    before = (tmp_path / 'integration/history.json').read_bytes()
    reparse(tmp_path, change)
    history = snapshot(tmp_path)['history']
    assert {i['status'] for i in history} == {expected}
    if change in {'layout', 'unsealed'}:
        assert {i['semantic_status'] for i in history} == {'active'}
        assert {i['spatial_status'] for i in history} == {
            'LAYOUT_CHANGED' if change == 'layout' else 'LAYOUT_UNAVAILABLE'}
    merged = merge_integrations(tmp_path)
    assert merge_integrations(tmp_path) == merged
    with (generation(tmp_path, 'effective') / 'events.csv').open() as stream:
        events = list(csv.DictReader(stream))
    assert len(events) == (2 if expected == 'active' else 1)
    assert (tmp_path / 'integration/history.json').read_bytes() == before


def test_unchanged_layout_can_be_semantically_conflicting(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    target = next(k for k, v in view['targets'].items() if v['kind'] == 'event')
    path = tmp_path / 'event.csv'
    write_csv(path, [{'page_ref': REF, 'revision': view['revision'], 'target': target,
                     'date': '2020-11-12', 'time': '14:00', 'direction': 'U', 'word_indices': '[30]'}])
    assert submit(tmp_path, path, ingest=True)['persisted'] == 1
    evidence_path = tmp_path / 'events/page_evidence.jsonl'
    evidence = json.loads(evidence_path.read_text())
    evidence['punches'][0]['time'] = '14:15'
    evidence_path.write_text(json.dumps(evidence) + '\n')
    publish_parsed(tmp_path)
    item, = snapshot(tmp_path)['history']
    assert item['spatial_status'] == 'VALID'
    assert item['semantic_status'] == item['status'] == 'conflicting'
    assert 'SEMANTIC_CONFLICT' in item['conflict_reasons']


def test_invalid_parent_blocks_child_even_with_current_child_anchor(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    parent = {'page_ref': REF, 'revision': view['revision'], 'target': 'row-date:2020-11-13',
              'date': '2020-11-13', 'time': '', 'direction': '', 'bbox': '[1,30,10,40]'}
    path = tmp_path / 'parent.csv'
    write_csv(path, [parent])
    assert submit(tmp_path, path, ingest=True)['persisted'] == 1
    reparse(tmp_path, 'layout')
    current, = snapshot(tmp_path)['pages']
    event = dict(parent, revision=current['revision'], target='new-event:row-date:2020-11-13:1',
                 time='08:00', direction='E', bbox='[20,30,40,40]', depends_on=parent['target'])
    write_csv(path, [event])
    result = submit(tmp_path, path, ingest=True)
    assert result['counts'] == {'DEPENDENCY_REJECTED': 1}
    assert result['persisted'] == 0


def test_old_reconciliation_generation_requires_merge_before_consumption(tmp_path, monkeypatch):
    from core.semantic import merge
    from core.semantic.downstream import current_effective, filter_effective
    from core.semantic.inspection import available_generations
    publish(tmp_path)
    publish_parsed(tmp_path)
    with monkeypatch.context() as prior:
        prior.setattr(merge, 'MERGE_ALGORITHM', merge.MERGE_ALGORITHM - 1)
        old = merge_integrations(tmp_path)
    assert available_generations(tmp_path)['status'] == 'merge_required'
    with pytest.raises(ValueError, match='stale'):
        current_effective(tmp_path)
    with pytest.raises(ValueError, match='stale'):
        filter_effective(tmp_path)
    current = merge_integrations(tmp_path)
    assert current['generation'] != old['generation']
    assert current_effective(tmp_path) == current
    assert available_generations(tmp_path)['status'] == 'current'


@pytest.mark.parametrize('change', ['layout','unsealed'])
def test_corroborated_historical_punch_survives_graphical_change(tmp_path, change):
    publish(tmp_path)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    target = next(k for k, v in view['targets'].items() if v['kind']=='event')
    path = tmp_path/'event.csv'
    write_csv(path,[dict(page_ref=REF,revision=view['revision'],target=target,date='2020-11-12',
                         time='14:00',direction='U',word_indices='[30]')])
    assert submit(tmp_path,path,ingest=True)['persisted']==1
    reparse(tmp_path,change)
    item, = snapshot(tmp_path)['history']
    assert item['status']=='active' and item['spatial_status']!='VALID'
    merge_integrations(tmp_path)
    page=next(read_documents(tmp_path,'effective'))['pages'][0]
    event=next(e for e in page['entities'] if e['type']=='event' and e['provenance']['origin']=='ai_integration')
    assert event['anchor']['method']=='none'
    assert page['quality']['effective_state']=='READY'
