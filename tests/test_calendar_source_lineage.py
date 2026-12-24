from copy import deepcopy

import pytest

from core.integration.ai_review_materialization import merge_ai_documents
from core.integration.calendar_source_lineage import bind_calendar_lineage
from core.semantic.publication import read_documents
from core.workspace.store import Workspace
from test_ai_review_apply import setup, event
from test_manual_period import setup as setup_workspace


def added(documents, clock):
    return next(e for d in documents for p in d['pages'] for e in p['entities']
                if e['type'] == 'event' and e['value']['event_time_hhmm'] == clock)


def test_fill_calendar_preserves_other_ai_entity_identity_and_provenance(tmp_path):
    original = setup(tmp_path, [event('18:00', 'U'), event('08:00', 'E', None)], resolved=False)
    docs = list(read_documents(tmp_path, 'parsed'))
    before, report = merge_ai_documents(docs, original)
    assert report['counts']['unresolved'] == 1
    changed = deepcopy(original)
    changed['pages'][0]['observations'][1].update(day=13, date='2020-11-13')
    without, _ = merge_ai_documents(docs, changed)
    assert added(without, '18:00')['id'] != added(before, '18:00')['id']
    derived = bind_calendar_lineage(changed, original, 'lot')
    after, report = merge_ai_documents(docs, derived)
    assert added(after, '18:00') == added(before, '18:00')
    assert added(after, '08:00')['value']['date'] == '2020-11-13'
    assert report['counts'].get('unresolved', 0) == 0
    assert merge_ai_documents(docs, derived)[0] == after
    assert original['pages'][0]['observations'][1]['day'] is None


def test_reject_calendar_lineage_that_changes_read_clock(tmp_path):
    original = setup(tmp_path, [event('18:00','U'), event('08:00','E',None)])
    changed = deepcopy(original)
    changed['pages'][0]['observations'][1].update(day=13, date='2020-11-13', time='08:01')
    with pytest.raises(ValueError, match='only fill'):
        bind_calendar_lineage(changed, original, 'lot')


def test_workspace_lineage_keeps_manual_revision_and_requires_saved_predecessor(tmp_path):
    root = tmp_path / 'lot'
    doc, _ = setup_workspace(root, has_period=True, observations=[
        event('18:00','U'), event('08:00','E',None)])
    ref = doc['pages'][0]['page_ref']
    ws = Workspace(tmp_path / 'workspace.sqlite')
    ws.import_lot('lot', root)
    prior = next(s for s in ws.sources('lot') if s['kind']=='ai')
    target = next(e for e in ws.page('lot',ref)['page']['entities']
                  if e['type']=='event' and e['value']['event_time_hhmm']=='18:00')
    ws.edit_event('lot', ref, 'UPDATE', {'time':'18:05'}, target['id'], 'verified PDF')
    changed = deepcopy(prior['payload'])
    changed['pages'][0]['observations'][1].update(day=13, date='2020-11-13')
    fake = deepcopy(prior['payload'])
    fake['source']['run_id'] = 'not-recorded'
    fake_new = deepcopy(fake)
    fake_new['pages'][0]['observations'][1].update(day=13, date='2020-11-13')
    bad = bind_calendar_lineage(fake_new, fake, 'lot')
    with pytest.raises(ValueError, match='not a recorded source'):
        ws.stage_ai('lot', bad, ingest=True)
    derived = bind_calendar_lineage(changed, prior['payload'], 'lot')
    ws.stage_ai('lot',derived,ingest=True)
    new = next(s for s in ws.sources('lot') if s['kind']=='ai' and s['id']!=prior['id'])
    ws.set_active('lot',new['id'],True,replace=True)
    effective = ws.page('lot',ref)['page']
    assert any(e['id']==target['id'] and e['value']['event_time_hhmm']=='18:05'
               for e in effective['entities'])
    assert any(e['type']=='event' and e['value']['event_time_hhmm']=='08:00'
               and e['value']['date']=='2020-11-13' for e in effective['entities'])
    assert next(s for s in ws.sources('lot') if s['id']==prior['id'])['payload']==prior['payload']

def test_second_calendar_derivation_retains_first_and_original_identity(tmp_path):
    original = setup(tmp_path, [event('18:00','U'), event('08:00','E',None),
                                event('20:00','U',None)], resolved=False)
    docs = list(read_documents(tmp_path,'parsed'))
    first = deepcopy(original)
    first['pages'][0]['observations'][1].update(day=13,date='2020-11-13')
    first = bind_calendar_lineage(first,original,'lot')
    after_first,_ = merge_ai_documents(docs,first)
    second=deepcopy(first)
    second['pages'][0]['observations'][2].update(day=14,date='2020-11-14')
    second=bind_calendar_lineage(second,first,'lot')
    after_second,_=merge_ai_documents(docs,second)
    assert added(after_second,'18:00')==added(after_first,'18:00')
    assert added(after_second,'08:00')==added(after_first,'08:00')
    assert added(after_second,'20:00')['value']['date']=='2020-11-14'
