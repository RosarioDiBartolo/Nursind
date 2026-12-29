import pytest

from api.inspector_evidence import sealed, trial, expectations
from core.pipeline.fingerprints import fingerprint


def test_trial_is_display_only_and_requires_exact_medium_frame():
    detail = {'page': 8}
    boxes = [[0, 0, .1, .2], [.2, 0, .4, .2]]
    event = dict(timestamp='2021-04-26 21:10:00', direction='U', candidate_event='proposal',
                 medium_anchor=dict(layout_revision='layout', boxes=boxes, word_indices=[0, 1]),
                 pdf_anchor=dict(parts=boxes), receipt='receipt')
    packet = dict(ref='ref', source_digest='pdf', page=8, baseline_detail=fingerprint(detail),
                  events=[event], proofs=[])
    snapshot = dict(trial_only=True, approval=None, status='HOLD_HISTORY', publication='PROPOSAL_ONLY',
                    packet=packet, lot='lot', existing=[], gaps=[], result=dict(before=dict(open=0)))
    reading = dict(ref='ref', page=8, lot='lot', source_sha256='pdf', receipt_sha256='receipt',
                   rotation_ccw=0, layout_revision='layout',
                   items=[dict(id=f'word:{i}', kind='words', bbox=b) for i, b in enumerate(boxes)])
    result = trial(snapshot, reading, detail)
    assert result['proposed'][0]['boxes'] == boxes
    assert 'packet' not in result and result['trial_only']
    for changes in [dict(rotation_ccw=90), dict(layout_revision='old'), dict(items=[]),
                    dict(receipt_sha256='other')]:
        assert trial(snapshot, dict(reading, **changes), detail)['proposed'][0]['boxes'] == []
    with pytest.raises(ValueError):
        trial(snapshot, reading, {})
    with pytest.raises(ValueError):
        sealed(b'{}', 'wrong')


def test_e1_unsearched_is_not_empty_and_alias_cannot_inherit_evidence():
    record = dict(source='published', summary={}, identity=dict(page_ref='ref', source_digest='pdf',
                  layout_revision='layout'), searches=[dict(kind='expected_punch_lane', status='NOT_SEARCHED')])
    report = dict(pages=[dict(physical=['pdf', 5], sources=[record])])
    reading = dict(ref='ref', page=5, source_sha256='pdf')
    result, = expectations(report, reading, 'other')
    assert not result['aligned']
    assert result['searches'][0]['status'] == 'NOT_SEARCHED'
    assert not list(expectations(report, dict(reading, ref='alias'), 'layout'))
