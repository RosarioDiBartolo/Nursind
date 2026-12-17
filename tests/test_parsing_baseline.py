"""Regression tests for the independent parsing baseline."""
from core.tools.parsing_baseline import compare_page, independent_reference, summarize
from test_gap_v4 import punch


def page(state='PARTIAL', entities=(), digest='source'):
    return dict(page_ref='p', page_record={'quality_state': state},
                entities=list(entities),
                integration_context={'page': {'source_digest': digest}})


def reviewed(observations=(), status='ok', page_type=None, **metadata):
    result = page()
    if page_type is not None:
        metadata['document_classification'] = {'page_type': page_type}
    result['ai_review'] = dict(status=status, observations=list(observations), metadata=metadata,
                               date_resolutions={'1': {'date': '2020-11-12'}})
    return result


def event(time='08:00', direction='E', day=12, full='2020-11-12'):
    return dict(type='event', time=time, direction=direction, day=day, date=full)


def test_parsed_not_effective_and_distinct_keys():
    parsed = page(entities=[punch('a', 12, '08:00', 'E')])
    effective = reviewed([event(), event(), event('14:00', 'U')])
    effective['entities'] = [punch('b', 12, '14:00', 'U')]
    row = compare_page(parsed, effective)
    assert row['ai_event_occurrences'] == 3
    assert row['ai_complete_keys'] == 2
    assert row['matched_keys'] == 1
    assert row['missing_events'] == [('2020-11-12', '14:00', 'U')]
    assert summarize([row])['reference_recall_pct'] == 50


def test_never_use_merge_resolutions_or_inferred_direction():
    effective = reviewed([event(full=None), event('14:00', 'U')],
                         direction_inference={'events': [{'input_index': 2}]})
    row = compare_page(page(), effective)
    assert row['ai_complete_keys'] == 0
    assert row['incomplete_reference'] == {'incomplete_event': 2, 'date': 1, 'direction': 1}
    assert row['parser_only_keys'] is None
    assert row['reference_class'] == 'attendance_with_events'


def test_period_only_from_independent_review():
    period = dict(type='period', value='2020-11')
    obs = event(full=None)
    keys, _, _ = independent_reference({'observations': [obs, period]})
    assert keys == {('2020-11-12', '08:00', 'E')}
    keys, _, missing = independent_reference({'observations': [
        obs, period, dict(type='date', value='2020-12-01')]})
    assert not keys and missing['date'] == 1


def test_classification_requires_positive_evidence_for_empty():
    rows = [
        compare_page(page('NON_ATTENDANCE'), reviewed([event()], status='partial')),
        compare_page(page(), reviewed(page_type='attendance')),
        compare_page(page(), reviewed(page_type='non_attendance')),
        compare_page(page(), reviewed(page_type='attendance', status='truncated')),
        compare_page(page(), reviewed()),
    ]
    total = summarize(rows)
    assert total['excluded_pages_with_ai_events'] == 1
    assert total['zero_event_reference_not_excluded'] == 2
    assert total['classification_comparable_pages'] == 3
    assert rows[-1]['reference_class'] == 'unknown'
    assert rows[-1]['parser_only_keys'] is None


def test_unverified_source_and_partial_reference():
    parsed = page(entities=[punch('a', 12, '08:00', 'E')], digest='other')
    effective = reviewed([event()])
    assert compare_page(parsed, effective)['reference_status'] == 'source_unverified'
    row = compare_page(page(entities=parsed['entities']), reviewed([event('09:00')], status='partial'))
    assert row['missing_keys'] == 1
    assert row['parser_only_keys'] is None


def test_full_reference_parser_only_is_disagreement():
    row = compare_page(page(entities=[punch('a', 12, '08:00', 'E')]),
                       reviewed([event('09:00')]))
    assert row['parser_only_keys'] == 1
    assert row['parser_only_events'] == [('2020-11-12', '08:00', 'E')]
