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


def test_all_operational_actions_exclude_prior_review_but_census_retains():
    from core.tools.review_campaign_exclusion import OPERATIONAL_ACTIONS
    history = ReviewHistory(complete=True)
    history.record_source(dict(id='accepted-ai', lot='A', ref='doc#p1', kind='ai', origin='ai', active=1,
                               payload={'pages': [page(status='partial')]}))
    history.record(page(lot='B', ref='manual#p2', digest=B, number=2), 'visual-manual')
    rows = [page(residual_gaps=3), page(lot='Z', ref='other#p2', digest=B, number=2, residual_gaps=2),
            page(ref='unreviewed#p3', number=3, residual_gaps=7)]
    for operation in OPERATIONAL_ACTIONS:
        result = history.admit(rows, operation=operation)
        assert result['assignments'] == [rows[2]]
        assert result['counts'] == {'PRIOR_REVIEW': 2}
        with pytest.raises(ValueError, match='protected or unattested'):
            history.require_admitted(rows, operation=operation)
    census = history.diagnostic_census(rows)
    assert census['publication'] == 'DIAGNOSTIC_ONLY'
    assert len(census['rows']) == 3
    assert sum(x['assignment']['residual_gaps'] for x in census['rows']) == 12
    assert all(x['operational_action'] == 'HOLD' for x in census['rows'])
    assert census['counts'] == {'PRIOR_REVIEW': 2, 'NO_PRIOR_REVIEW': 1}
    assert history.evidence_classes['accepted-ai:0'] == {'CANONICAL_REVIEW_SOURCE'}
    assert history.evidence_classes['visual-manual'] == {'REVIEW_EXPOSURE'}


def test_unknown_dispatch_and_incomplete_history_hold_every_operational_action():
    from core.tools.review_campaign_exclusion import OPERATIONAL_ACTIONS
    history = ReviewHistory()
    history.record(page(), 'unknown', evidence_class='UNKNOWN_DISPATCH')
    candidate = page(ref='candidate#p2', number=2)
    for operation in OPERATIONAL_ACTIONS:
        with pytest.raises(ValueError, match='not fully attested'):
            history.admit([candidate], operation=operation)
    census = history.diagnostic_census([page(), candidate])
    assert census['counts'] == {'PRIOR_REVIEW': 1, 'HISTORY_NOT_ATTESTED': 1}
    assert {x['operational_action'] for x in census['rows']} == {'HOLD'}
    with pytest.raises(ValueError, match='Unknown operational admission action'):
        history.admit([page()], operation='compose_existing')


def test_accepted_source_is_not_removed_or_mutated_by_admission():
    from copy import deepcopy
    source = dict(id='existing', lot='A', ref='doc#p1', kind='ai', origin='ai', active=1,
                  payload={'pages': [page(status='partial', observations=[{'event': 'E07:00'}])]})
    original = deepcopy(source)
    history = ReviewHistory(complete=True)
    history.record_source(source)
    result = history.admit([page()], operation='gap_closure')
    assert result['counts'] == {'PRIOR_REVIEW': 1}
    assert source == original
    assert history.evidence_classes['existing:0'] == {'CANONICAL_REVIEW_SOURCE'}
