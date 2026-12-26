from copy import deepcopy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace.manual_evidence import recovery_gap_payload,apply_confirmations


def fixture(kind='accepted_manual_recovery'):
    box=[.1,.2,.3,.4]
    word=dict(word_index=1,text='E08:00',x0=10,y0=20,x1=30,y1=40,confidence=60)
    anchor=dict(word_indices=[1],boxes=[box],layout_revision='layout')
    gap=dict(gap_id='g',type='ocr_quality',reason='low_confidence_attendance_token',status='OPEN',reviewable=True,anchor=anchor,ocr_evidence={'text':word['text']},base_revision='base')
    row=dict(id='row',type='daily_row',anchor=anchor,value={})
    date=dict(id='date',type='date',parent_id='row',anchor=anchor,value={'date':'2024-01-01'})
    event=dict(id='e',type='event',parent_id='row',anchor=anchor,value={'event_ts':'2024-01-01 08:00:00','event_time_hhmm':'08:00','event_kind':'E','date':'2024-01-01','daily_row_id':'row','extraction_status':'RESOLVED','pairing_status':'READY'})
    visual=dict(word_index=1,layout_revision='layout',raw_word_sha=fingerprint(word),visual_bbox=[10,20,30,40])
    parent=dict(revision_id='parent',status='active',source_digest='source',effective_entity_id='e',action='CREATE',changes={'position':{'bbox':box}},visual_proof=visual)
    payload={k:v for k,v in parent.items() if k not in ('status','conflict_reasons','effective_entity_id')}
    proof=dict(kind=kind,parent_revision='parent',parent_visual_digest=fingerprint(visual),parent_lot='lot',
               parent_source_payload_digest=fingerprint(payload),parent_source_id=fingerprint(['lot','p','history',payload]))
    if kind=='manual_visual_confirmation':proof.update(ledger_sha256='ledger',image_sha256='image',printed='E08:00')
    if kind=='approved_ocr_overlay':
        word['ocr_recovery']=dict(kind='visual_change',review_ref='accepted',proposed='08:00')
        proof['overlay_digest']=fingerprint(word['ocr_recovery'])
    page=dict(page_ref='p',geometry={'layout_revision':'layout'},integration_context={'page':{'source_digest':'source'},'spatial_context':{'width':100,'height':100,'words':[word]}},entities=[row,date,event],entity_revisions=[parent],gaps=[gap])
    binding=dict(schema='nursind.ocr_gap_recovery_binding.v1',source_digest='source',page_ref='p',word_index=1,word_digest=fingerprint(word),layout_revision='layout',bbox=box,row_id='row',row_digest=fingerprint(row),target_id='e',target_digest=fingerprint(event),reading=['2024-01-01','08:00','E'],proof=proof)
    return page,binding


def item(page,binding):
    return dict(revision_id='confirmation',source_digest='source',**recovery_gap_payload(page,'g','accepted visual',binding))


@pytest.mark.parametrize('kind',['accepted_manual_recovery','manual_visual_confirmation','approved_ocr_overlay'])
def test_exact_acceptance(kind):
    page,b=fixture(kind)
    assert apply_confirmations(page,[item(page,b)])[0]['status']=='active'
    assert page['gaps'][0]['status']=='MANUAL_CLOSED'


@pytest.mark.parametrize('change',['token','source','layout','parent_revoked','target','row','competing','position'])
def test_replay_reopens_or_rejects_changed_evidence(change):
    original,b=fixture();confirmation=item(original,b);page=deepcopy(original)
    if change=='token':page['integration_context']['spatial_context']['words'][0]['text']='E08:01'
    if change=='source':page['integration_context']['page']['source_digest']='other'
    if change=='layout':page['geometry']['layout_revision']='other'
    if change=='parent_revoked':page['entity_revisions'][0]['status']='revoked'
    if change=='target':page['entities'][2]['value']['event_ts']='2024-01-01 08:01:00'
    if change=='row':page['entities'][0]['value']['anything']=1
    if change=='competing':page['entities'].append({**page['entities'][2],'id':'duplicate'})
    if change=='position':page['entities'][2]['anchor']['boxes']=[[0,0,.1,.1]]
    assert apply_confirmations(page,[confirmation])[0]['status']=='conflicting'
    assert page['gaps'][0]['status']=='OPEN'


def test_unaccepted_proposal_and_complex_approved_token_rejected():
    page,b=fixture('approved_ocr_overlay')
    page['integration_context']['spatial_context']['words'][0].pop('ocr_recovery')
    b['word_digest']=fingerprint(page['integration_context']['spatial_context']['words'][0])
    with pytest.raises(ValueError):item(page,b)
    page,b=fixture('approved_ocr_overlay')
    word=page['integration_context']['spatial_context']['words'][0];word['text']='E08:00-1-2';b['word_digest']=fingerprint(word);page['gaps'][0]['ocr_evidence']['text']=word['text']
    with pytest.raises(ValueError):item(page,b)


def test_date_dependency_changed_reopens():
    page,b=fixture('manual_visual_confirmation')
    b.update(target_id='date',target_digest=fingerprint(page['entities'][1]),reading=['2024-01-01',None,None],dependent_events={'e':fingerprint(page['entities'][2])})
    confirmation=item(page,b);changed=deepcopy(page);changed['entities'][2]['value']['event_ts']='2024-01-02 08:00:00'
    assert apply_confirmations(changed,[confirmation])[0]['status']=='conflicting'
    assert changed['gaps'][0]['status']=='OPEN'
    assert apply_confirmations(page,[confirmation])[0]['status']=='active'


def test_tuple_anchor_is_same_canonical_single_token():
    page,b=fixture()
    confirmation=item(page,b)
    page['entities'][2]['anchor']={**page['entities'][2]['anchor'],'word_indices':(1,), 'boxes':([.1,.2,.3,.4],)}
    assert apply_confirmations(page,[confirmation])[0]['status']=='active'


def test_clock_only_parent_cannot_certify_multi_component_word():
    page,b=fixture()
    word=page['integration_context']['spatial_context']['words'][0];word['text']='E08:00-1-2'
    page['gaps'][0]['ocr_evidence']['text']=word['text']
    b['word_digest']=fingerprint(word)
    parent=page['entity_revisions'][0];parent['visual_proof']['raw_word_sha']=b['word_digest']
    payload={k:v for k,v in parent.items() if k not in ('status','conflict_reasons','effective_entity_id')}
    b['proof'].update(parent_visual_digest=fingerprint(parent['visual_proof']),parent_source_payload_digest=fingerprint(payload),parent_source_id=fingerprint(['lot','p','history',payload]))
    with pytest.raises(ValueError):item(page,b)
