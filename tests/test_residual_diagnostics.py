import json
from copy import deepcopy

import pytest

from core.integration.ai_review_apply import apply_lot
from core.semantic.diagnostics import diagnose
from core.semantic.merge import merge_integrations
from core.semantic.publication import generation, publish, read_documents
from test_ai_review_apply import event, setup


def fixture():
    return dict(page_ref='p', page_record=dict(quality_reasons='error_unresolved_movements'),
                quality=dict(parser='PARTIAL'), integration_context=dict(
                    row_dates={'l':dict(date='2020-11-12')},
                    targets={'t':dict(line='l',evidence=dict(time='14:00'))}),
                gaps=[dict(type='unresolved_event',status='OPEN',gap_id='t',integration_target='t'),
                      dict(type='page_review',status='OPEN',gap_id='p')],
                entities=[dict(type='event',id='e',anchor={},value=dict(
                    event_time_hhmm='14:00',event_ts='2020-11-12 14:00:00',event_kind='U'),
                    ai_evidence=dict(direction_method=dict(method='page_alternation')))])


def test_inference_is_not_a_missing_punch_and_warnings_are_orthogonal():
    page = fixture()
    before = deepcopy(page)
    gaps, q = diagnose(page)
    assert gaps['t'] == ('INFERRED_DIRECTION','medium','e')
    assert (q['extraction'],q['reliability'],q['traceability']) == ('complete','inferred','warnings')
    assert not q['residual_reasons'] and page == before
    page['quality'].update(state_revision={'value':'PARTIAL'},effective_state='PARTIAL')
    assert diagnose(page)[1]['extraction']=='partial'
    page['quality'].pop('state_revision')
    page['entities'].append(dict(page['entities'][0],id='another'))
    assert diagnose(page)[0]['t'][0]=='AMBIGUOUS_EVENT'


def test_expected_slots_do_not_prove_a_missing_clock_or_a_complete_page():
    page = fixture()
    page['integration_context']['targets']['t']=dict(line='l',direction='E',evidence={'text':'06:00'})
    page['gaps'][0]['depends_on']=['d']
    page['gaps'].append(dict(type='unresolved_date',status='OPEN',gap_id='d'))
    gaps,q = diagnose(page)
    assert gaps['t'][:2]==('EXPECTED_EVENT','low')
    assert gaps['d'][:2]==('EXPECTED_DATE','low')
    assert q['extraction']=='partial'
    page['entities'].clear()
    assert diagnose(page)[1]['extraction']=='unknown'


def test_conflicting_day_and_incomplete_evidence_never_count_as_critical():
    page=fixture()
    target=page['integration_context']['targets']['t']
    target['evidence'].update(time='16:00')
    assert diagnose(page)[0]['t'][0]=='UNKNOWN_DIRECTION'
    target['evidence']['direction']='E'
    assert diagnose(page)[0]['t'][:2]==('MISSING_EVENT','critical')
    target['evidence']['weekday_mismatch']=True
    assert diagnose(page)[0]['t'][0]=='DATE_CONFLICT'
    page['gaps'].append(dict(type='unresolved_period',status='OPEN',gap_id='m'))
    assert diagnose(page)[0]['m'][0]=='UNRESOLVED_PERIOD'


def test_report_refresh_matches_full_merge_and_keeps_all_payloads(tmp_path,monkeypatch):
    payload=setup(tmp_path,[event('14:00','U')],resolved=False)
    info,_=apply_lot(tmp_path,payload)
    folder=generation(tmp_path,'effective',info)
    report=json.loads((folder/'merge_report.json').read_bytes())
    assert report.pop('diagnostics')['extraction']=={'complete':1}
    meta={k:v for k,v in info.items() if k not in {
        'stage','generation','schema_version','document_hashes','publication_protocol'}}
    docs=list(read_documents(tmp_path,'effective',info))
    legacy=publish(tmp_path,'effective',docs,meta,report)
    assert legacy!=info
    from core.semantic import merge
    monkeypatch.setattr(merge,'merge_documents',lambda *a,**kw:pytest.fail('unexpected replay'))
    assert merge_integrations(tmp_path)==info
    assert merge_integrations(tmp_path)==info
    assert docs==list(read_documents(tmp_path,'effective'))


def test_explorer_exposes_the_same_categories_without_mutating_sources():
    from core.explorer.priorities import annotate
    page=fixture()
    before=deepcopy(page)
    items=[dict(id=g['gap_id'],kind='semantic_gap',detail=g) for g in page['gaps']]
    items.append(dict(id='e',kind='semantic_event',detail=page['entities'][0]))
    gaps,summary=diagnose(page)
    annotate(items,page['integration_context']['targets'],gaps)
    assert items[0]['diagnostic_category']=='INFERRED_DIRECTION'
    assert items[0]['candidate_id']=='e' and items[0]['priority']=='medium'
    assert items[-1]['inferred_direction'] and items[-1]['warning']
    assert summary['inferred_events']==1 and page==before


@pytest.mark.parametrize('action',['ambiguous','global_conflict','unresolved','skipped'])
def test_inference_never_hides_an_unresolved_ai_decision(action):
    _,q=diagnose(fixture(),[{'action':action}])
    assert 'AI_REVIEW' in q['blockers']
    assert q['extraction']=='partial'
    assert q['residual_reasons']==['error_unresolved_movements']


def test_duplicate_candidates_cannot_share_one_inferred_event():
    page = fixture()
    page['gaps'].append(dict(page['gaps'][0], gap_id='second'))
    gaps, summary = diagnose(page)
    assert gaps['second'] == gaps['t'] == ('AMBIGUOUS_EVENT', 'high', None)
    assert summary['extraction'] == 'partial'
    assert summary['inferred_events'] == 1


def test_current_direction_provenance_takes_precedence_over_original_ai():
    page = fixture()
    page['entities'][0]['attribute_provenance'] = {'direction': {'origin': 'manual'}}
    gaps, summary = diagnose(page)
    assert gaps['t'] == ('UNASSOCIATED_EVENT', 'medium', 'e')
    assert summary['inferred_events'] == 0


def test_only_explained_parser_signals_are_discounted():
    page = fixture()
    page['page_record']['quality_reasons'] += ';absence_not_proven_for_all_daily_rows;other'
    _, summary = diagnose(page, [dict(action='protected', association='exact', entity_id='e')])
    assert summary['residual_reasons'] == ['absence_not_proven_for_all_daily_rows', 'other']
    assert summary['blockers'] == ['PAGE_REVIEW']
    assert summary['extraction'] == 'partial'


def test_other_day_clock_is_not_a_date_conflict():
    page = fixture()
    evidence = page['integration_context']['targets']['t']['evidence']
    evidence.update(direction='U')
    page['integration_context']['row_dates']['l']['date'] = '2020-11-13'
    gaps, quality = diagnose(page)
    assert gaps['t'][0] == 'MISSING_EVENT'
    assert quality['operational_impact'] == {'missing': 1, 'page': 1}
    evidence.update(weekday_mismatch=True)
    assert diagnose(page)[1]['date_causes'] == {'weekday_mismatch': 1}


def test_ai_severity_uses_final_representation_not_decision_action(tmp_path):
    from core.semantic.issue_priorities import observation_priority, page_issue_priority
    from core.explorer.priorities import decision_priority
    payload = setup(tmp_path, [event(), event('18:00', 'U', day=None)], resolved=False)
    _, report = apply_lot(tmp_path, payload)
    page = next(read_documents(tmp_path, 'effective'))['pages'][0]
    _, summary = diagnose(page, report['decisions'])
    assert summary['ai_priorities'] == {'critical': 1}
    assert summary['ai_issues'] == {'missing_day': 1}
    assert decision_priority(dict(action='unresolved', input_index=1)) == (None, None)
    for reason in ('missing_day', 'missing_period', 'missing_direction', 'protected', 'ambiguous'):
        assert observation_priority(dict(reason=reason)) == 'critical'
        assert decision_priority(dict(action='protected', input_index=2), dict(reason=reason)) == ('critical', reason)
    assert page_issue_priority('review_pending') == 'high'
    assert page_issue_priority('extraction_error') == 'critical'
