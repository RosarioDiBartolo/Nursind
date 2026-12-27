import json
from pathlib import Path
import pytest

from core.pipeline_audit.findings import audit_gold
from core.pipeline_audit.signatures import signatures
from core.pipeline_audit.journal import initialize,persist,existing
from core.pipeline_audit.review_export import review_proposal


def case(raw=(),eff=(),gold_events=None,label='complete_readable'):
    event=dict(date='2020-01-02',time='07:30',direction='E',bbox=[.1,.2,.2,.25])
    event2=dict(date='2020-01-02',time='16:00',direction='U',bbox=[.4,.2,.5,.25])
    gold_events=gold_events if gold_events is not None else [event,event2]
    s=dict(sample_id='s',lot='L',ref='D#p1',source_digest='a'*64,layout_revision='b'*64,
           page_no=1)
    g=dict(s,label_status=label,events=gold_events,printed_midnight_markers=[],unreadable_regions=[])
    b=dict(status='FROZEN',stages={
        'parsed':dict(events=list(raw),functional_state='READY',unresolved_events=0),
        'effective':dict(events=list(eff),functional_state='READY',unresolved_events=0)})
    return dict(selection=s,baseline=b,gold=g,gold_id='g',dataset_id='d',case_key='c'),event,event2


def page(words=()):
    return dict(integration_context=dict(spatial_context=dict(words=list(words))))


def identity(bound=True):
    return dict(frame_verified=bound,width=100,height=100,rotation_ccw=0)


def test_separate_primary_mechanisms_and_confirmed_receipt():
    r,e1,e2=case()
    r['baseline']['stages']['parsed']['events']=[e2]
    rep=dict(parsed_events=[e1,e2],effective_events=[e1,e2],receipt_sha='r',
             parsed=dict(state_after='READY'),effective=dict(state_after='READY'))
    g=audit_gold(r,page(),identity(),rep,'VERIFIED')
    assert [f['primary'] for f in g['findings']]==['FROZEN_PARSE_RECOVERABLE','EFFECTIVE_REPRESENTATION_LOSS']
    assert g['metrics']['effective']['missing']==2 and g['metrics']['replay_effective']['matched']==2
    assert g['findings'][0]['evidence']['replay_receipt_sha']=='r'


def test_no_token_cause_requires_source_and_exact_frame_or_remains_unknown():
    r,e1,e2=case(gold_events=[])
    r['gold']['events']=[e1]
    result=audit_gold(r,page(),identity(),None,'VERIFIED')
    assert result['findings'][0]['primary']=='OCR_NO_TOKEN_AT_PRINTED_OCCURRENCE'
    bad=audit_gold(r,page([dict(x0=10,y0=20,x1=20,y1=25,word_index=1)]),identity(),None,'VERIFIED')
    assert bad['findings'][0]['primary']=='UNRESOLVED_OCR_OR_PARSE'
    assert audit_gold(r,page(),identity(False),None,'VERIFIED')['findings'][0]['primary']=='UNRESOLVED_OCR_OR_PARSE'
    assert audit_gold(r,page(),identity(),None,'MISSING')['findings'][0]['confidence']=='HOLD_HISTORICAL_DIFFERENCE'


def test_duplicate_literal_partial_match_never_attributes_arbitrary_physical_box():
    r,e1,e2=case()
    another=dict(e1,bbox=[.5,.4,.6,.45])
    r['gold']['events']=[e1,another]
    r['baseline']['stages']['parsed']['events']=[e1]
    r['baseline']['stages']['effective']['events']=[e1]
    g=audit_gold(r,page(),identity(),None,'VERIFIED')
    assert len(g['findings'])==1 and g['findings'][0]['evidence']['physical_bbox'] is None
    assert g['findings'][0]['primary']=='UNRESOLVED_OCR_OR_PARSE'


def test_partial_gold_no_unverified_extra_claim_and_midnight_marker_exempt():
    r,e1,e2=case(label='partial_unreadable',gold_events=[])
    r['baseline']['stages']['parsed']['events']=[e1]
    r['baseline']['stages']['effective']['events']=[e1]
    assert not audit_gold(r,page(),identity(),None,'VERIFIED')['findings']
    r['gold']['label_status']='complete_readable';marker=dict(e1,time='24:00')
    r['gold']['printed_midnight_markers']=[marker]
    r['baseline']['stages']['parsed']['events']=[marker]
    r['baseline']['stages']['effective']['events']=[marker]
    assert not audit_gold(r,page(),identity(),None,'VERIFIED')['findings']


def test_signatures_are_potential_or_hold_not_confirmed():
    visual=dict(candidates=[dict(kind='no_token_ink',id='v')])
    s=signatures({'gaps':[]},'HOLD_NO_VERIFIED_DATED_ROWS',[],visual,None,None,visual_bound=False)
    assert {x['signature_id'] for x in s}=={'VISUAL_NO_TOKEN_INK','STRUCTURE_UNBOUND'}
    assert all(x['status']=='HOLD_UNBOUND' for x in s)
    bound=signatures({'gaps':[]},'SHADOW',[],visual,None,None,visual_bound=True)
    assert bound[0]['status']=='POTENTIAL_ONLY'


def test_incremental_replacement_removes_superseded_child_projection(tmp_path):
    p=tmp_path/'audit.sqlite'; db=initialize(p,{'revision':1})
    base=dict(lot='L',ref='D#p1',input_sha='old',cohort='random_ready',status='SCORED')
    f=dict(finding_id='f',primary='UNKNOWN',confidence='HOLD_HISTORICAL_DIFFERENCE')
    persist(db,base,[f],[dict(signature_id='s',count=1,status='POTENTIAL_ONLY')],None)
    db.commit();assert existing(db,'L','D#p1')=='old'
    persist(db,dict(base,input_sha='new'),[],[],None);db.commit()
    assert db.execute('select count(*) from findings').fetchone()[0]==0
    assert db.execute('select count(*) from signatures').fetchone()[0]==0
    assert existing(db,'L','D#p1')=='new'
    db.close()
    with pytest.raises(ValueError):initialize(p,{'revision':2})


def test_review_complete_reference_does_not_emit_ambiguous_partial_payload():
    r,e1,e2=case(label='uncertain')
    assert review_proposal(r,{},None)['status']=='HOLD_INCOMPLETE_OR_UNCERTAIN_LABEL'

def test_upstream_watermark_can_grow_but_producer_cannot_change(tmp_path):
    from core.pipeline_audit.journal import verify_upstream_transition,update_meta
    db=initialize(tmp_path/'audit.sqlite',{'revision':1})
    seal={'producer':'a','revision':1}
    old=dict(visual=[dict(seal=seal,rows=10)],replay=[],geometry=None,obligations=None)
    update_meta(db,'upstream',old)
    verify_upstream_transition(db,dict(old,visual=[dict(seal=seal,rows=11)]))
    with pytest.raises(ValueError):
        verify_upstream_transition(db,dict(old,visual=[dict(seal=seal,rows=9)]))
    with pytest.raises(ValueError):
        verify_upstream_transition(db,dict(old,visual=[dict(seal={'producer':'b'},rows=11)]))
    db.close()
