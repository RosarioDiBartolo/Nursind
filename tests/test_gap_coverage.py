from copy import deepcopy

from core.semantic.ai_quality import reassess
from core.semantic.diagnostics import diagnose
from core.semantic.quality_report import snapshot, final_report
from core.integration.ai_review_apply import apply_lot
from core.semantic.publication import read_documents
from test_ai_review_apply import setup, event


def scenario(root):
    payload = setup(root, [event('14:00', 'U')], resolved=False)
    _, report = apply_lot(root, payload)
    page = list(read_documents(root, 'effective'))[0]['pages'][0]
    page['entities'] = [e for e in page['entities'] if e['type'] == 'event']
    page['ai_review']['observations'].append(dict(type='period', value='2020-11'))
    view = page['integration_context']
    view['row_dates'] = {}
    view['targets'] = dict(month=dict(kind='period'), date=dict(kind='date', line='new'),
                           exit=dict(kind='event', line='new', evidence=dict(time='14:00', direction='U')))
    page['gaps'] = [
        dict(gap_id=k, integration_target=k, type='unresolved_'+v['kind'], status='OPEN',
             depends_on={'date':['month'], 'exit':['date']}.get(k, []), reviewable=True)
        for k, v in view['targets'].items()]
    page['gaps'].append(dict(page['gaps'][-1], gap_id='alias'))
    return page, report['decisions']


def test_indirect_chain_aliases_and_revocation(tmp_path):
    page, decisions = scenario(tmp_path)
    original = deepcopy(page['entities'])
    baseline = snapshot([page])
    reassess(page, decisions)
    assert [g['status'] for g in page['gaps']] == ['COVERED'] * 4
    assert all(g['resolved_by'] == [decisions[0]['entity_id']] for g in page['gaps'])
    assert not diagnose(page, decisions)[0]
    report = final_report([page], baseline)
    assert report['gap_resolution']['newly_covered'] == 4
    assert report['pages_with_reviewable_gaps']['effective'] == 0
    assert page['entities'] == original
    saved = deepcopy(page)
    reassess(page, decisions)
    assert page == saved
    reassess(page, [dict(decisions[0], action='global_conflict')])
    assert all(g['status'] == 'OPEN' and 'resolved_by' not in g for g in page['gaps'])


def test_indirect_proof_never_guesses_between_rows_or_overrides_calendar(tmp_path):
    page, decisions = scenario(tmp_path)
    for mode in ('rows', 'weekday', 'month', 'day', 'cycle', 'distinct_tokens'):
        sample = deepcopy(page)
        view = sample['integration_context']
        if mode == 'rows':
            view['targets']['second'] = dict(view['targets']['exit'], line='other')
            sample['gaps'][-1]['integration_target'] = 'second'
        elif mode == 'weekday':
            view['row_dates']['new'] = dict(weekday_mismatch=True)
        elif mode == 'month':
            sample['ai_review']['observations'][-1]['value'] = '2020-12'
        elif mode == 'day':
            view['row_dates']['new'] = dict(day=13)
        elif mode == 'cycle':
            sample['gaps'][0]['depends_on'] = ['exit']
        else:
            for index, gap in enumerate(sample['gaps'][2:]):
                gap['anchor'] = dict(word_indices=[index])
        reassess(sample, decisions)
        assert all(g['status'] == 'OPEN' for g in sample['gaps'][1:]), mode


def test_aliases_do_not_cover_other_punch_or_competing_day(tmp_path):
    page, decisions = scenario(tmp_path)
    view = page['integration_context']
    view['targets']['entry'] = dict(kind='event', line='new', evidence=dict(time='08:00', direction='E'))
    page['gaps'].append(dict(page['gaps'][-1], gap_id='entry', integration_target='entry'))
    other = deepcopy(page)
    reassess(page, decisions)
    assert [g['status'] for g in page['gaps']] == ['COVERED'] * 4 + ['OPEN']
    assert page['page_record']['review_required']
    event_id = decisions[0]['entity_id']
    rival = deepcopy(next(e for e in other['entities'] if e['id'] == event_id))
    rival['id'] = 'another-day'
    rival['value'].update(date='2020-11-13', event_ts='2020-11-13 14:00:00')
    other['entities'].append(rival)
    other['ai_review']['observations'].pop()
    reassess(other, decisions + [dict(decisions[0], entity_id=rival['id'])])
    assert other['gaps'][0]['status'] == 'COVERED'
    assert all(g['status'] == 'OPEN' for g in other['gaps'][1:])
