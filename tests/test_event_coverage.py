"""Coverage must count actual final punch representation, never parser gaps."""
from core.semantic.event_coverage import page_coverage, aggregate
from test_gap_v4 import punch


def page(observations=None, entities=()):
    result = dict(page_ref='p', entities=list(entities), gaps=[{'status':'OPEN'}] * 100)
    if observations is not None:
        result['ai_review'] = dict(status='ok', observations=observations)
    return result


def event(time='08:00', direction='E', day=12, full=None):
    return dict(type='event', time=time, direction=direction, day=day, date=full)


def test_counts_observations_against_final_values_without_gap_or_anchor():
    obs = [event(full='2020-11-12'), event(full='2020-11-12'),
           event(time='09:00', full='2020-11-12'), event(time='10:00')]
    p = page(obs, [punch('a', 12, '08:00', 'E'), punch('b', 12, '09:00', 'U')])
    result = page_coverage(p, [dict(input_index=3, action='confirmed', entity_id='b')])
    assert result['observed_ai'] == 4
    assert result['represented'] == 2
    assert result['not_recovered'] == 2
    assert result['represented_unique'] == 1
    assert result['duplicate_complete_observations'] == 1
    assert result['not_recovered_reasons'] == {'not_in_effective': 1, 'missing_period': 1}


def test_complete_context_and_missing_attributes_are_separate():
    p = page([dict(type='period', value='2020-11'), event(),
              event(day=None, direction=None), event(direction=None)],
             [punch('a', 12, '08:00', 'E')])
    result = page_coverage(p)
    assert result['represented'] == 1
    assert result['not_recovered'] == 2
    assert result['missing_attributes'] == {'date': 1, 'direction': 2}
    assert result['not_recovered_reasons'] == {'missing_day': 1, 'missing_direction': 1}


def test_no_review_is_unknown_and_excluded_events_are_not_covered():
    entity = punch('a', 12, '08:00', 'E')
    entity['excluded'] = True
    p = page([event(full='2020-11-12')], [entity])
    rows = [page_coverage(page()), page_coverage(p)]
    assert aggregate(rows)['unreviewed_pages'] == 1
    assert aggregate(rows)['coverage_pct'] == 0
    assert aggregate(rows[:1])['coverage_pct'] is None
    assert rows[1]['effective_ready'] == 0
    assert rows[1]['not_recovered'] == 1


def test_partial_review_does_not_certify_document_completeness():
    p = page([event(full='2020-11-12')], [punch('a', 12, '08:00', 'E')])
    p['ai_review']['status'] = 'truncated'
    row = page_coverage(p)
    assert row['represented'] == 1
    assert row['complete_review_pages'] == 0
    assert row['incomplete_review_pages'] == 1
