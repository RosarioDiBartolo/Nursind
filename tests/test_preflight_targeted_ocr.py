from collections import Counter
import json
from hashlib import sha256
from pathlib import Path
import sys
import pytest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'/'scripts'))
import preflight_targeted_ocr as p
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import FRAME


def row(ref='D#p1',eligibility='POSSIBLY_UNREVIEWED_NOT_CERTIFIED',cert=False,**kw):
    r=dict(lot='Blocco 1/L/artifacts',page_ref=ref,source_digest='a'*64,original_page=1,
           projection_ref_matches=True,gap_signals=3,projected_review_status='not_reviewed',
           reconciliation=dict(eligibility=eligibility,operationally_eligible=cert,
              reviewed_receipts=[],hold_reasons=[],pending_receipt_scopes=[],batch_membership=[]))
    r['reconciliation'].update(kw);return r


def write_ledger(tmp_path,rows):
    data=dict(schema=p.REVIEW_SCHEMA,workspace_revision=3505,candidate_universe=len(rows),
              operational_eligible=sum(r['reconciliation']['operationally_eligible'] for r in rows),records=rows)
    raw=json.dumps(data).encode();path=tmp_path/'ledger.json';path.write_bytes(raw)
    return path,sha256(raw).hexdigest()


def test_provisional_never_promoted_and_unknown_review_holds(tmp_path):
    a=row(pending_receipt_scopes=['pending'])
    path,digest=write_ledger(tmp_path,[a])
    _,rows=p.load_cohort(path,digest,3505)
    assert rows[0][1]=='HOLD_HISTORY_NOT_CERTIFIED'
    assert len(p.ordered_candidates(rows))==1 and p.ordered_candidates(rows,True)==[]
    with pytest.raises(ValueError,match='sha'):p.load_cohort(path,'x',3505)


def test_scoped_attested_record_needs_clean_evidence_and_aliases(tmp_path):
    a=row(eligibility='UNREVIEWED_ATTESTED_SCOPE',cert=True)
    b=row(ref='X#p1')
    path,digest=write_ledger(tmp_path,[a,b])
    _,rows=p.load_cohort(path,digest,3505)
    assert rows[0][1]=='HOLD_PHYSICAL_REVIEW_ALIAS'
    assert p.review_status(a)=='CERTIFIED_UNREVIEWED'
    a['reconciliation']['pending_receipt_scopes']=['unknown']
    with pytest.raises(ValueError,match='pending receipt'):p.review_status(a)


def test_existing_history_overlap_different_layout_and_padding():
    t={'identity':{'layout_revision':'b'*64,'word_indices':[1],'bbox':[10,10,20,20]}}
    other=dict(layout='c'*64,words=[],bbox=[50,50,60,60])
    assert p.prior_conflict(t,[other])=='HOLD_PRIOR_LAYOUT_UNBOUND'
    other.update(layout='b'*64,bbox=[20.5,10,30,20])
    assert p.prior_conflict(t,[other])=='HOLD_PRIOR_OCR_OVERLAP'
    other['bbox']=[50,50,60,60]
    assert p.prior_conflict(t,[other]) is None


def task(bbox=[.1,.1,.2,.2],source='a'*64):
    bid=fingerprint([source,1,'b'*64,0,bbox])
    return dict(id=bid,identity=dict(lot='L',ref='D#p1',source_digest=source,page_no=1,
         layout_revision='b'*64,rotation_ccw=0,frame=FRAME),bbox=bbox,words=[1],
         strategy='LOCAL_OCR',execution_admissible=True,publication='PROPOSAL_ONLY',
         selection=dict(identity=dict(bbox=[v*100 for v in bbox])))


def test_no_executable_batch_without_both_gates():
    t=task();physical=('a'*64,1)
    assert p.assemble_batch([t],{physical:'HOLD_HISTORY_NOT_CERTIFIED'},1,prior_complete=True)[0]==[]
    assert p.assemble_batch([t],{physical:'CERTIFIED_UNREVIEWED'},1,prior_complete=False)[0]==[]
    result,_=p.assemble_batch([t],{physical:'CERTIFIED_UNREVIEWED'},1,prior_complete=True)
    assert result==[t]


def test_bounded_prior_budget_is_explicit_incomplete_without_reads(tmp_path,monkeypatch):
    file=tmp_path/'receipt.json';file.write_bytes(b'not parsed, deliberately too big')
    monkeypatch.setattr(p.historical,'receipt_files',lambda _:iter([file]))
    _,info=p.prior_inventory(tmp_path,{'a'*64},1)
    assert info['complete'] is False and info['scanned_files']==0
