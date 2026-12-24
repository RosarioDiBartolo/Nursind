"""Fill-only page periods, durable deferred publication, and AI recovery."""
from copy import deepcopy
from conftest import detached_fixture_catalog

import pytest

from core.integration.ai_review_apply import apply_lot
from core.integration.ai_review_state import INPUT
from core.integration.manual_period import period_status, submit_period, history_entries
from core.semantic.downstream import current_effective
from core.semantic.event_coverage import page_coverage
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from test_inspector_refresh import server
from test_semantic_pipeline import publish, publish_parsed


def setup(root, *, has_period=False, pages=1, observations=None):
    publish(root, has_period=has_period, page_count=pages)
    publish_parsed(root)
    doc = next(read_documents(root,'parsed'))
    payload = dict(schema='nursind.observations.v2',
                   source=dict(type='ai', model='test', run_id='trial'), pages=[])
    for page in doc['pages']:
        view = page['integration_context']
        payload['pages'].append(dict(page_ref=page['page_ref'], revision=view['revision'],
            source_digest=view['page']['source_digest'], status='ok',
            observations=observations if observations is not None else [
                dict(type='event', day=12, time='08:00', direction='E'),
                dict(type='event', day=None, time='18:00', direction='U')]))
    info, _ = apply_lot(root, payload)
    return doc, info


def save(root, doc, info, index=0, period='2020-11'):
    return submit_period(root, document_id=doc['document_id'], page_ref=doc['pages'][index]['page_ref'],
                         expected_generation=info['generation'], period=period)


def test_periods_accumulate_without_changing_published_effective(tmp_path):
    root = tmp_path/'lot'
    doc, info = setup(root, pages=2)
    original_ai = (root/INPUT).read_bytes()
    before = next(read_documents(root,'effective'))
    assert period_status(before['pages'][0])['blocked_observations'] == 1
    assert save(root, doc, info)['saved']
    with pytest.raises(ValueError,match='manual_period_already_entered'):
        save(root,doc,info,period='2020-12')
    catalog = detached_fixture_catalog(tmp_path)
    detail = catalog.explore(dict(lot='lot',stage='effective',doc='card.json',page='1'),catalog.revision('lot'))
    assert detail['pending_periods'] == 1
    assert detail['manual_period']['pending'] and not detail['manual_period']['eligible']
    assert detail['semantic']['effective']['calendar'] == []
    second = catalog.explore(dict(lot='lot',stage='effective',doc='card.json',page='2'),catalog.revision('lot'))
    assert second['manual_period']['eligible']
    assert save(root,doc,info,index=1)['saved']
    assert len(history_entries(root)) == 2
    assert next(read_documents(root,'effective')) == before
    with pytest.raises(ValueError,match='stale'):
        current_effective(root)
    merged = merge_integrations(root)
    assert merged != info
    after = next(read_documents(root,'effective'))
    for page in after['pages']:
        period, = [e for e in page['entities'] if e['type']=='period']
        assert period['value'] == {'year':2020,'month':11,'source':'manual_page_period'}
        assert period['provenance']['origin'] == 'manual_integration'
        punch, = [e for e in page['entities'] if e['type']=='event']
        assert punch['value']['event_ts'] == '2020-11-12 08:00:00'
        assert punch['attribute_provenance']['date']['origin'] == 'manual_integration'
        assert punch['attribute_provenance']['time']['origin'] == 'ai_integration'
        coverage = page_coverage(page)
        assert coverage['represented'] == 1
        assert coverage['not_recovered_reasons'] == {'missing_day':1}
        assert not period_status(page, history_entries(root))['eligible']
    assert next(read_documents(root,'parsed')) == doc
    assert (root/INPUT).read_bytes() == original_ai
    published = catalog.explore(dict(lot='lot',stage='effective',doc='card.json',page='1'),catalog.revision('lot'))
    assert published['semantic']['parsed']['calendar'] == []
    assert published['semantic']['effective']['calendar'] == [dict(period='2020-11', sources=['manual_integration'], explicit=True)]
    assert current_effective(root) == merged
    assert merge_integrations(root) == merged


@pytest.mark.parametrize('observations', [
    [dict(type='period',value='2020-11'),dict(type='event',day=12,time='08:00',direction='E')],
    [dict(type='event',date='2020-11-12',time='08:00',direction='E')],
])
def test_existing_calendar_cannot_be_overwritten(tmp_path, observations):
    doc, info = setup(tmp_path, observations=observations)
    with pytest.raises(ValueError,match='calendar_exists'):
        save(tmp_path,doc,info)
    assert not history_entries(tmp_path)


def test_existing_parser_period_and_invalid_month_are_rejected(tmp_path):
    doc, info = setup(tmp_path,has_period=True)
    with pytest.raises(ValueError,match='period_exists'):
        save(tmp_path,doc,info)
    with pytest.raises(ValueError):
        save(tmp_path,doc,info,period='2020-13')
    assert not history_entries(tmp_path)
