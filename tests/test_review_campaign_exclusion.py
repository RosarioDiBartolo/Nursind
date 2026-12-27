import pytest
from core.tools.review_campaign_exclusion import ReviewHistory, physical_identity

A = 'a' * 64
B = 'b' * 64


def page(ref='doc#p1', lot='A', digest=A, number=1, **rest):
    return dict(lot=lot, page_ref=ref, source_digest=digest, original_page=number, **rest)


def test_partial_ai_and_historical_alias_never_recur():
    history = ReviewHistory(complete=True)
    history.record_source(dict(id='ai-old', lot='A', ref='doc#p1', kind='ai', origin='ai', active=0,
                               payload={'pages': [page(status='partial')]}))
    result = history.exclude([page(lot='B', ref='alias#p1'), page(digest=B), page(ref='other#p2', number=2)])
    assert result['counts'] == {'PRIOR_REVIEW': 2}
    assert len(result['assignments']) == 1
    assert all(x['receipts'] == ['ai-old:0'] for x in result['blocked'])


def test_manual_history_stale_and_other_page():
    history = ReviewHistory(complete=True)
    history.record_source(dict(id='manual-old', lot='A', ref='doc#p1', kind='review', origin='manual', active=0,
                               payload={'evidence': {'source_digest': A, 'page_no': 1}, 'state': 'partial'}))
    result = history.exclude([page(digest=B), page(lot='B', ref='alias#p1'), page(ref='doc#p2', number=2)])
    assert result['counts'] == {'PRIOR_REVIEW': 2}
    assert result['assignments'][0]['original_page'] == 2


def test_unattested_history_blocks_campaign_but_diagnostics_available():
    history = ReviewHistory(complete=True)
    history.record_source(dict(id='old', lot='A', ref='doc#p1', kind='review', origin='manual',
                               payload={'state': 'closed'}))
    with pytest.raises(ValueError, match='not fully attested'):
        history.exclude([page(ref='new#p1')])
    result = history.diagnose([page()])
    assert result['counts'] == {'PRIOR_REVIEW': 1}
    assert not result['inventory_complete']


def test_missing_or_conflicting_page_identity_fails_closed():
    history = ReviewHistory(complete=True)
    assert physical_identity(page(digest='not a sha')) is None
    assert physical_identity(page(ref='doc#p2')) is None
    result = history.exclude([page(digest=None), page(ref='doc#p2'), page()])
    assert result['counts'] == {'UNVERIFIED_IDENTITY': 2}
    assert result['assignments'] == [page()]


def test_pending_unknown_and_incomplete_inventory_never_override():
    history = ReviewHistory()
    history.record(page(status='unknown_send'), 'receipt:1')
    with pytest.raises(ValueError):
        history.exclude([page()])
    history.complete = True
    assert not history.exclude([page()])['assignments']


def test_attested_manual_binding_and_physical_duplicate():
    history = ReviewHistory(complete=True)
    history.record_source(dict(id='old', lot='A', ref='doc#p1', kind='review', origin='manual',
                               payload={'state': 'closed'}), attested_identity={'source_digest': A, 'page_no': 1})
    result = history.exclude([page(lot='Z', ref='alias#p1'), page(ref='other#p2', number=2, digest=B),
                              page(lot='Z', ref='alias#p2', number=2, digest=B)])
    assert result['counts'] == {'PRIOR_REVIEW': 1}
    assert len(result['assignments']) == 2  # existing unique_pages coalesces aliases while retaining assignments



def test_manifest_alias_and_malformed_assignment_fail_closed():
    history = ReviewHistory(complete=True)
    history.record_manifest([page(assignments=[page(lot='B', ref='alt#p1')])], 'manifest')
    assert history.exclude([page(lot='C', ref='new#p1')])['counts'] == {'PRIOR_REVIEW': 1}
    history.record_manifest([page(assignments=[page(lot='B', digest=B)])], 'corrupt-manifest')
    with pytest.raises(ValueError):
        history.exclude([page(digest=B)])
