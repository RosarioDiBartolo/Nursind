import pytest
from core.punch_coverage.benchmarks.coverage_acceptance import (
    choose, coverage_decision, matched_boxes, zero_error_bound, sealed, evaluate, validate_seal,
)


def test_scope_random_cluster_and_states():
    rows=[dict(lot='B/L'+str(i%2),ref=f'd{i}__x#p{j}',doc_key=f'd{i}__x',source_digest=str(i),state=state) for i in range(10) for j,state in enumerate(('READY','EXCLUDED','HOLD'))]
    selected=choose(rows,'seed',3,5)
    assert len(selected)==8
    assert len({r['source_digest'] for r in selected})==8
    assert selected==choose(list(reversed(rows)),'seed',3,5)
    assert {r['state'] for r in selected if r['arm']=='stratified_challenge'}=={'READY','EXCLUDED','HOLD'}


def test_missing_or_unproven_evidence_never_complete():
    assert coverage_decision({'inventory_exhaustive':True})=='INDETERMINATE'
    assert coverage_decision({'inventory_exhaustive':True,'regions':[{'region_id':'x','status':'VERIFIED_EMPTY'}]})=='INDETERMINATE'
    assert coverage_decision({'inventory_exhaustive':True,'regions':[{'region_id':'x','status':'VERIFIED_EMPTY','evidence_id':'ink-v1'}]})=='SUPPORTED'
    assert coverage_decision({'signal':'SUSPECT','inventory_exhaustive':True})=='SUSPECT'
    assert matched_boxes([[0,0,.2,.2],[0,0,.2,.2]],[[0,0,.2,.2]])==1
    assert zero_error_bound(299)<.01<zero_error_bound(298)


def test_evaluator_retains_multiset_and_missing_gold():
    a=dict(sample_id='a',source_digest='sha',page_no=1,layout_revision='l',state='READY',arm='random_ready')
    b=dict(a,sample_id='b',source_digest='sha2')
    m=sealed(dict(revision=1,records=[a,b])); common=dict(manifest_id=m['id'],revision=1)
    event=dict(date='2025-01-01',time='10:00',direction='E')
    old=sealed(dict(common,records=[dict(sample_id='a',status='FROZEN',stages=dict(effective=dict(events=[event])))]))
    pred=sealed(dict(common,records=[dict(a,events=[event,event],detection_signal='SUSPECT',inventory_exhaustive=True,regions=[dict(region_id='r',evidence_id='proof',status='REPRESENTED')]),dict(b,inventory_exhaustive=True,regions=[dict(region_id='r',evidence_id='proof',status='REPRESENTED')])]))
    gold=sealed(dict(common,records=[dict(a,label_status='complete_readable',events=[event,event],omission_boxes=[[0,0,.1,.1]])]))
    result=evaluate(m,old,pred,gold)
    assert result['overall']['counts']['correct_proposed']==1
    assert result['overall']['counts']['unknown_ready']==1
    assert result['detection_before_recovery']['detection_recall']==1
    assert result['acceptance']=='INCONCLUSIVE_OR_FAILED'
    with pytest.raises(ValueError):validate_seal(dict(m,revision=2))
