import json
from copy import deepcopy

from core.integration.service import submit, snapshot
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import read_documents, generation, publish as publish_generation
from core.semantic.models import validate_document, event_pairing_status
from test_semantic_pipeline import publish, REF


def test_observation_batch_is_independent_and_idempotent(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    parsed = next(read_documents(tmp_path, 'parsed'))
    revision = parsed['pages'][0]['integration_context']['revision']
    raw = {'page_ref': REF, 'revision': revision, 'time': '07:35', 'direction': 'E',
           'date': None, 'daily_row_id': None,
           'spatial_anchor': {'coordinate_space':'upright_layout_normalized_top_left',
                              'word_indices':[20]}}
    other = {**raw, 'spatial_anchor':{'coordinate_space':'pdf_rendered_normalized_top_left',
                                     'bbox':[.2,.1,.4,.125]}, 'model':'second'}
    bad = {**raw, 'time':'27:00'}
    path = tmp_path / 'observations.json'
    path.write_text(json.dumps({'schema':'nursind.observations.v1','observations':[raw, other, bad]}))
    assert submit(tmp_path,path,ingest=True,strict=True)['blocked']
    assert submit(tmp_path,path,ingest=False)['accepted']==2
    assert submit(tmp_path,path,ingest=True)['persisted']==2
    assert submit(tmp_path,path,ingest=True)['counts']=={'DUPLICATE':2,'INVALID':1}
    observations = snapshot(tmp_path)['observations']
    assert all(o['date'] is None for o in observations)
    assert all(o['status']=='pending' for o in observations)
    merge_integrations(tmp_path)
    page = next(read_documents(tmp_path,'effective'))['pages'][0]
    assert page['entities']==parsed['pages'][0]['entities']
    assert page['observations'][0]['reconciliation']['state']=='POSSIBLE_CORRECTION'
    assert page['observations'][1]['reconciliation']['state']=='REVIEW_COORDINATES'
    assert (generation(tmp_path,'effective')/'events.csv').read_bytes()==(generation(tmp_path,'parsed')/'events.csv').read_bytes()
    assert next(read_documents(tmp_path,'parsed'))==parsed


def test_undated_event_is_retained_but_not_exported(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    original = next(read_documents(tmp_path,'parsed'))
    doc = deepcopy(original)
    page = doc['pages'][0]
    event = deepcopy(next(e for e in page['entities'] if e['type']=='event'))
    event.update(id='event:undated', parent_id=REF)
    event['value'].update(event_id='undated', event_ts=None, date=None,
                          daily_row_id=None, event_time_hhmm='14:35', event_kind='U')
    page['entities'].append(event)
    validate_document(doc)
    assert event_pairing_status(event)=='UNRESOLVED_DATE'
    from core.semantic.gap_summary import summarize
    publish_generation(tmp_path,'effective',[doc],{
        'test':'undated', 'parsed_generation': generation(tmp_path,'parsed').name,
        'merge_algorithm':'synthetic'}, {'gap_states':summarize([doc])['gap_states']})
    effective = next(read_documents(tmp_path,'effective'))
    assert any(e['id']=='event:undated' for e in effective['pages'][0]['entities'])
    assert (generation(tmp_path,'effective')/'events.csv').read_bytes()==(generation(tmp_path,'parsed')/'events.csv').read_bytes()
