from copy import deepcopy

from core.semantic.manual_gap_review import MANUAL, apply_page, reviewed_gaps


def gap(key, status='OPEN', **fields):
    return dict(gap_id=key, status=status, reason='test', anchor={'boxes': [[0, 0, 1, 1]]}, **fields)


def test_manual_closure_roundtrip_keeps_every_field_and_automatic_status():
    page = {'gaps': [gap('a', depends_on=['b']), gap('b', reviewable=False),
                     gap('c', 'RESOLVED', resolved_by=['entity']),
                     gap('d', 'COVERED'), gap('e', 'CONFLICTING')],
            'entities': [{'id': 'entity'}]}
    before = deepcopy(page)
    review = reviewed_gaps(page)
    closed = apply_page(page, review)
    assert [g['status'] for g in closed['gaps']] == [MANUAL, MANUAL, 'RESOLVED', 'COVERED', 'CONFLICTING']
    assert apply_page(closed, None) == before
    assert apply_page(closed, review) == closed
    assert page == before


def test_new_or_changed_gaps_are_not_implicitly_closed():
    original = {'gaps': [gap('a'), gap('b')]}
    review = reviewed_gaps(original)
    current = {'gaps': [gap('a'), gap('b', reason_detail='new evidence'),
                        gap('c'), gap('d', 'RESOLVED')]}
    closed = apply_page(current, review)
    assert [g['status'] for g in closed['gaps']] == [MANUAL, 'OPEN', 'OPEN', 'RESOLVED']
    assert apply_page(closed, None) == current
