from copy import deepcopy

from core.semantic.manual_gap_review import MANUAL, apply_page, reviewed_gaps
from core.semantic.page_state import refresh_state
from core.explorer.review import navigation


def gap(key, status='OPEN', **fields):
    return dict(gap_id=key, type='page_review', status=status, reason='test',
                anchor={'boxes': [[0, 0, 1, 1]]}, **fields)


def test_manual_closure_roundtrip_keeps_every_field_and_automatic_status():
    page = refresh_state(dict(page_ref='fixture', quality={}, page_record={}, entities=[],
                              gaps=[gap('a', depends_on=['b']), gap('b', reviewable=False),
                                    gap('c', 'RESOLVED', resolved_by=['entity']),
                                    gap('d', 'COVERED'), gap('e', 'CONFLICTING')]))
    before = deepcopy(page)
    review = reviewed_gaps(page)
    closed = apply_page(page, review)
    assert [g['status'] for g in closed['gaps']] == [MANUAL, 'OPEN', 'RESOLVED', 'COVERED', MANUAL]
    assert apply_page(closed, None) == before
    assert apply_page(closed, review) == closed
    assert page == before


def test_new_or_changed_gaps_are_not_implicitly_closed():
    original = {'gaps': [gap('a'), gap('b')]}
    review = reviewed_gaps(original)
    current = refresh_state(dict(page_ref='fixture', quality={}, page_record={}, entities=[],
                                 gaps=[gap('a'), gap('b', reason_detail='new evidence'),
                                       gap('c'), gap('d', 'RESOLVED')]))
    closed = apply_page(current, review)
    assert [g['status'] for g in closed['gaps']] == [MANUAL, 'OPEN', 'OPEN', 'RESOLVED']
    assert apply_page(closed, None) == current


def test_navigation_survives_current_page_leaving_the_review_filter():
    def row(page):
        return dict(employee='e', name='n', doc='d', page=page)
    rows = [row(1), row(3), row(5)]
    assert navigation(rows, row(3)) == (1, 1, row(1), row(5))
    assert navigation(rows, row(2)) == (None, 1, row(1), row(3))
    assert navigation(rows, row(0)) == (None, 0, None, row(1))
    assert navigation(rows, row(6)) == (None, 3, row(5), None)
    assert navigation([], row(2)) == (None, 0, None, None)
