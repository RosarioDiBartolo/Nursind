import pytest
from core.workspace import analysis_orientation_followup as f


def test_only_unique_canonical_request(monkeypatch):
    candidate={'candidate_id':'c','bbox':[0,0,.1,.1]}
    target={'candidate':candidate}
    a={'request_id':'a'}
    monkeypatch.setattr(f.recovery,'atomic_requests',lambda *_:[(a,candidate,None),(a,candidate,None)])
    assert f.exact_atomic({}, {},target)==(a,candidate,None)
    monkeypatch.setattr(f.recovery,'atomic_requests',lambda *_:[(a,candidate,None),({'request_id':'b'},candidate,None)])
    assert f.exact_atomic({}, {},target) is None
    monkeypatch.setattr(f.recovery,'atomic_requests',lambda *_:[(a,{**candidate,'bbox':[0,0,.2,.2]},None)])
    with pytest.raises(ValueError):f.exact_atomic({}, {},target)


def test_no_global_limit_expansion():
    assert f.MAX_FRESH==100
    with pytest.raises(ValueError):f.build(None,None,None,None,None,None,None,max_fresh=101)
