import hashlib
from pathlib import Path
import pytest

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import FRAME
from core.tools.local_ocr_resources import (
    HostSample,choose_profile,plan_reservations,read_verified_source,
    reverify_source_before_commit,MAX_SOURCE_BYTES,
)


def profile(samples,current=0,active=False,physical=4):
    return choose_profile(samples,physical_cores=physical,logical_cores=8,
                          upstream_active=active,current_workers=current)


def test_hardware_scale_up_only_with_sustained_capacity():
    healthy=HostSample(25,18,80,.5)
    assert profile([healthy]).workers==1
    assert (profile([healthy]*3).workers,profile([healthy]*3).intra_op_threads)==(2,2)
    assert (profile([healthy]*3,current=2).workers,
            profile([healthy]*3,current=2).intra_op_threads)==(4,1)
    assert profile([healthy]*3,current=2,physical=2).workers==1
    assert profile([healthy]*3,active=True).paused


@pytest.mark.parametrize('bad', [
    HostSample(25,18,80,6),HostSample(25,18,80,None),
    HostSample(70,18,80,1),HostSample(25,10,80,1)
])
def test_pressure_or_unknown_disk_downgrades_immediately(bad):
    healthy=HostSample(25,18,80,.5)
    assert profile([healthy,healthy,bad],current=4).workers==1


@pytest.mark.parametrize('bad',[HostSample(90,18,80,1),HostSample(25,5,80,1),
                                 HostSample(25,18,6,1),HostSample(25,18,80,9)])
def test_stop_dispatch_on_resource_pressure(bad):
    assert profile([bad],current=4).paused


def entry(source='a'*64,page=1,layout='b'*64,bbox=(.1,.1,.2,.2),words=(),rotation=0):
    return {'id':fingerprint([source,page,layout,rotation,list(bbox)]),
            'identity':{'source_digest':source,'page_no':page,'layout_revision':layout,
                        'frame':FRAME,'rotation_ccw':rotation},
            'bbox':list(bbox),'words':list(words),'strategy':'LOCAL_OCR',
            'execution_admissible':True,'publication':'PROPOSAL_ONLY'}


def plan(entries,prior=(),states=None,**opts):
    return plan_reservations(entries,prior=prior,
        review_state=states if states is not None else {('a'*64,1):'UNREVIEWED',
        ('a'*64,2):'UNREVIEWED',('c'*64,1):'UNREVIEWED'},
        workers=2,producer_verified=opts.get('producer_verified',True),
        history_complete=opts.get('history_complete',True))


def test_source_affinity_and_disjoint_coordinator_reservations():
    a=entry(); b=entry(page=2); c=entry(source='c'*64)
    colliding=entry(bbox=(.15,.1,.3,.2))
    report=plan([a,b,c,colliding])
    assert report['accepted_ids']==[a['id'],b['id'],c['id']]
    assert report['held']==[{'id':colliding['id'],'reason':'HOLD_BATCH_PHYSICAL_OVERLAP'}]
    groups=[g for lane in report['worker_source_groups'] for g in lane]
    assert len(groups)==2 and groups[0]['roi_ids']==[a['id'],b['id']]
    assert report['new_ocr_calls']==0


def test_prior_overlap_including_changed_layout_and_unknown_review_holds():
    a=entry(); b=entry(layout='d'*64,bbox=(.5,.5,.7,.7))
    assert plan([b],prior=[a])['held'][0]['reason']=='HOLD_PRIOR_OR_INFLIGHT_OVERLAP'
    assert plan([a],states={})['held'][0]['reason']=='HOLD_REVIEWED_OR_UNKNOWN'
    assert plan([a],states={('a'*64,1):'REVIEWED'})['held'][0]['reason']=='HOLD_REVIEWED_OR_UNKNOWN'
    a['execution_admissible']=False
    assert plan([a])['held'][0]['reason']=='HOLD_NOT_ADMISSIBLE'


def test_unverified_history_producer_or_duplicate_roi_fails_closed():
    a=entry()
    for opts in ({'producer_verified':False},{'history_complete':False}):
        with pytest.raises(ValueError):plan([a],**opts)
    with pytest.raises(ValueError):plan([a,a])
    with pytest.raises(ValueError):plan([dict(a,id='stale')])


def test_exact_bytes_and_group_recheck(tmp_path):
    p=tmp_path/'source.pdf';p.write_bytes(b'fake bytes for hash-only unit test')
    h=hashlib.sha256(p.read_bytes()).hexdigest()
    raw=read_verified_source(p,h)
    assert raw==p.read_bytes()
    reverify_source_before_commit(p,h)
    with pytest.raises(ValueError,match='bounded cache'):
        read_verified_source(p,h,max_bytes=3)
    p.write_bytes(b'different')
    with pytest.raises(ValueError,match='source bytes mismatch'):read_verified_source(p,h)
    with pytest.raises(ValueError,match='source changed'):reverify_source_before_commit(p,h)
