import csv
import json
from copy import deepcopy

from core.explorer.diagnostics import continuation
from core.integration.ai_review_apply import apply_lot
from core.semantic.publication import generation, read_documents
from test_ai_review_apply import setup, event
from core.semantic.ai_quality import reassess, POLICY
from core.semantic.merge import effective_inputs_match, history_revision
from core.semantic.source import current_parsed


def gap_preview(page, decisions):
    if page['quality'].get('gap_policy') or not page.get('ai_review'):
        return None
    copy = {**page, 'gaps':[dict(g) for g in page['gaps']],
            'quality':dict(page['quality']), 'page_record':dict(page['page_record'])}
    reassess(copy, decisions)
    return [g['gap_id'] for g, old in zip(copy['gaps'], page['gaps'])
            if g['status'] == 'RESOLVED' and old['status'] == 'OPEN']


def test_reassess_after_merge_updates_publications_and_preserves_input(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    info, report = apply_lot(tmp_path, payload)
    folder = generation(tmp_path, 'effective', info)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    assert all(g['status']=='RESOLVED' and g['resolved_by'] for g in page['gaps'])
    assert page['quality']['effective_state']=='READY'
    with (folder/'pages.csv').open(encoding='utf-8-sig') as stream:
        assert next(csv.DictReader(stream))['review_required']=='False'
    summary = json.loads((folder/'gap_summary.json').read_bytes())
    merged = json.loads((folder/'merge_report.json').read_bytes())
    assert merged['gap_states']==summary['gap_states']=={'RESOLVED':2}
    assert merged['effective_complete']==1
    assert merged['gap_resolution']['newly_resolved'] == 2
    assert merged['gap_categories']['parsed']['reviewable'] == {'OPEN':2}
    assert merged['page_states']['effective'] == {'READY':1}
    assert merged['review_required']['effective'] == 0
    assert info['ai_gap_policy'] == POLICY
    args = current_parsed(tmp_path), history_revision(tmp_path)
    assert effective_inputs_match(info, *args, root=tmp_path)
    for stale in (None, 'ai-gap-v1'):
        assert not effective_inputs_match(dict(info, ai_gap_policy=stale), *args, root=tmp_path)
    assert all(g['status']=='OPEN' for g in list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps'])
    assert apply_lot(tmp_path,payload)[0]==info
    legacy = deepcopy(page)
    legacy['quality'].pop('gap_policy')
    legacy['gaps'] = list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps']
    snapshot = deepcopy(legacy)
    assert len(gap_preview(legacy,report['decisions']))==2
    assert legacy == snapshot
    for decision in ('protected','global_conflict','ambiguous','unresolved'):
        assert gap_preview(legacy,[dict(report['decisions'][0],action=decision)]) == []


def test_wrong_day_does_not_close_clock(tmp_path):
    payload = setup(tmp_path,[event('14:00','U',day=13)],resolved=False)
    apply_lot(tmp_path,payload)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    assert all(g['status']=='OPEN' for g in page['gaps'])
    assert not page['quality']['effective_complete']


def test_cross_page_candidate_is_not_a_punch():
    record = dict(parser_id='movement_list', source_doc_json='one.json',page_no=2)
    page = dict(page_record=record, geometry={}, entities=[], ai_review=dict(observations=[
        dict(type='event',direction='U',time='14:07',bbox=[.3,.02,.4,.03]),
        dict(type='event',direction='E',date='2015-04-12',bbox=[.3,.06,.4,.07])]))
    previous = dict(page_record=dict(record,page_no=1),entities=[
        dict(type='event',value=dict(event_kind='E',event_time_hhmm='07:56',event_ts='2015-04-11 07:56:00'),
             anchor=dict(boxes=[[.3,.93,.4,.94]]))])
    decisions = [dict(input_index=1,action='unresolved',reason='missing_day')]
    assert continuation(page,decisions,lambda:previous)['date']=='2015-04-11'
    assert page['entities']==[]
    previous['page_record']['source_doc_json']='other.json'
    assert continuation(page,decisions,lambda:previous) is None


def test_dependency_order_cycles_and_manual_priority(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    _, report = apply_lot(tmp_path,payload)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    page['gaps'] = list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps']
    punch = next(g for g in page['gaps'] if g['type']=='unresolved_event')
    punch['depends_on'] = ['date']
    targets = page['integration_context']['targets']
    targets['date'] = dict(kind='date', line='l1')
    targets['period'] = dict(kind='period')
    for key, deps in [('date',['period']),('period',[])]:
        page['gaps'].append(dict(gap_id=key, type='unresolved_'+key, integration_target=key,
                                 depends_on=deps, reviewable=True, status='OPEN'))
    page['quality']['state_history'] = [dict(operation='SET_PAGE_STATE',status='active',
                                             value='PARTIAL',source_origin='manual_integration')]
    for dep in ('date','nonexistent'):
        blocked = deepcopy(page)
        blocked['gaps'][-1]['depends_on'] = [dep]
        reassess(blocked,report['decisions'])
        assert all(g['status']=='OPEN' for g in blocked['gaps'])
    reassess(page,report['decisions'])
    assert all(g['status']=='RESOLVED' for g in page['gaps'] if g['type']!='manual_review')
    assert any(g['type']=='manual_review' and g['status']=='OPEN' for g in page['gaps'])
    assert page['quality']['computed_state']=='REVIEW_REQUIRED'
    assert page['quality']['effective_state']=='REVIEW_REQUIRED'
    assert page['page_record']['review_required']


def test_competing_final_event_prevents_confirmation(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    _, report = apply_lot(tmp_path,payload)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    page['gaps'] = list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps']
    entity = next(e for e in page['entities'] if e['id']==report['decisions'][0]['entity_id'])
    page['entities'].append(dict(entity, id='other'))
    reassess(page,report['decisions'])
    assert all(g['status']=='OPEN' for g in page['gaps'])
    assert not page['quality']['effective_complete']


def test_exact_protection_preserves_independent_proof_but_never_supplies_it(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    _, report = apply_lot(tmp_path,payload)
    final = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    decision = report['decisions'][0]
    protected = dict(decision, action='protected', association='exact')
    historical = deepcopy(final)
    reassess(historical,[protected])
    assert historical['quality']['effective_complete']
    historical['gaps'] = list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps']
    reassess(historical,[protected])
    assert all(g['status']=='OPEN' for g in historical['gaps'])
    reassess(final,[dict(protected, association='date_time')])
    assert not final['quality']['effective_complete']


def test_unique_clock_requires_documentary_direction_and_matching_day(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    _, report = apply_lot(tmp_path,payload)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    page['gaps'] = list(read_documents(tmp_path,'parsed'))[0]['pages'][0]['gaps']
    gap = next(g for g in page['gaps'] if g['type']=='unresolved_event')
    target = page['integration_context']['targets'][gap['integration_target']]
    target['evidence'] = dict(time='14:00',kind='punch_candidate',date='2020-11-12')
    target.pop('direction',None)
    entity = next(e for e in page['entities'] if e['id']==report['decisions'][0]['entity_id'])
    entity['ai_evidence']['direction_method'] = dict(method='page_alternation')
    reassess(page,report['decisions'])
    assert all(g['status']=='OPEN' for g in page['gaps'])
    entity['ai_evidence']['direction_method'] = dict(method='observed')
    provenance = entity['attribute_provenance']['direction']['ai_evidence']
    provenance['direction_method'] = dict(method='page_alternation')
    reassess(page,report['decisions'])
    assert all(g['status']=='OPEN' for g in page['gaps'])
    provenance['direction_method'] = dict(method='observed')
    reassess(page,report['decisions'])
    assert all(g['status']=='RESOLVED' for g in page['gaps'])
    entity['excluded'] = True
    reassess(page,report['decisions'])
    assert all(g['status']=='OPEN' for g in page['gaps'])


def test_existing_exact_duplicates_do_not_block_ai_confirmation(tmp_path):
    from copy import deepcopy
    from core.integration.ai_review_materialization import merge_ai_documents

    payload = setup(tmp_path, [event()])
    docs = list(read_documents(tmp_path, 'parsed'))
    page = docs[0]['pages'][0]
    target = next(e for e in page['entities'] if e['type']=='event')
    duplicate = deepcopy(target)
    duplicate['id'] += ':duplicate'
    page['entities'].append(duplicate)
    result, report = merge_ai_documents(docs, payload)
    final = result[0]['pages'][0]['entities']
    assert report['counts'] == {'confirmed':1}
    assert [e['id'] for e in final] == [e['id'] for e in page['entities']]
    assert report['decisions'][0]['entity_id'] in {target['id'], duplicate['id']}


def test_revised_value_must_still_match_even_when_id_is_unchanged(tmp_path):
    payload = setup(tmp_path, [event('14:00','U')], resolved=False)
    _, report = apply_lot(tmp_path,payload)
    page = list(read_documents(tmp_path,'effective'))[0]['pages'][0]
    key = report['decisions'][0]['entity_id']
    punch = next(e for e in page['entities'] if e['id']==key)
    page['entity_revisions'] = [dict(status='active', effective_entity_id=key,
        source_origin='manual_integration', changes={'time':'14:00'})]
    reassess(page, [])
    gap = next(g for g in page['gaps'] if g['type']=='unresolved_event')
    assert gap['resolution_method']=='revision_match'
    assert gap['resolution_origin']=='manual_integration'
    punch['value'].update(event_time_hhmm='14:15',event_ts='2020-11-12 14:15:00')
    page['entity_revisions'][0]['changes']['time']='14:15'
    reassess(page, [])
    assert all(g['status']=='OPEN' for g in page['gaps'])
