"""Direction reconstruction follows page order and preserves observed anchors."""
from copy import deepcopy

import pytest

from core.integration.review_directions import complete_page_directions


@pytest.mark.parametrize(('directions', 'expected'), [
    ([None, None, None], ['E', 'U', 'E']),
    ([None, 'E', None], ['U', 'E', 'U']),
    ([None, None, 'U', None], ['U', 'E', 'U', 'E']),
    (['E', 'E', None, 'U', None], ['E', 'E', 'U', 'U', 'E']),
])
def test_anchors_and_fallback_preserve_reading_order(directions, expected):
    page = dict(status='ok', observations=[dict(type='event', time='24:00' if i == 0 else '00:01',
                day=i + 1, direction=d) for i, d in enumerate(directions)])
    original = deepcopy(page)
    result, count = complete_page_directions(page)
    assert [r['direction'] for r in result['observations']] == expected
    assert page == original
    assert count == directions.count(None)
    audit = result['metadata']['direction_inference']['events']
    assert [r['input_index'] for r in audit] == [i + 1 for i, d in enumerate(directions) if d is None]
    assert all(r['original_direction'] is None for r in audit)


def test_non_events_do_not_change_alternation_and_each_page_resets():
    page = dict(status='ok', observations=[dict(type='period', value='2026-01'),
                dict(type='event', time='08:00'), dict(type='daily_row', day=3),
                dict(type='event', time='14:00')])
    for _ in range(2):
        result, count = complete_page_directions(page)
        assert count == 2
        assert result['observations'][1]['direction'] == 'E'
        assert result['observations'][3]['direction'] == 'U'


@pytest.mark.parametrize('status', ['error', 'skipped', 'partial', 'truncated'])
def test_incomplete_pages_are_not_reconstructed(status):
    page = dict(status=status, observations=[dict(type='event', time='08:00', direction=None)])
    assert complete_page_directions(page) == (page, 0)


def test_invalid_known_direction_is_not_overwritten():
    with pytest.raises(ValueError):
        complete_page_directions(dict(status='ok', observations=[dict(type='event', time='08:00', direction='?')]))
