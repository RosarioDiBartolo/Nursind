import json
from copy import deepcopy

from core.pipeline.fingerprints import file_digest,fingerprint
from core.tools.expected_punch_visual_receipts import VisualReceipts
from test_expected_punch_effective_filter import fixture,SOURCE


def setup(tmp_path,monkeypatch):
    layout,page,candidate=fixture();layout['rotation_ccw']=0;rev=fingerprint(layout)
    page.update(page_ref='ref',page_record=dict(source_digest=SOURCE,page_no=1))
    page['geometry']['layout_revision']=rev;page['integration_context']['revision']='prior'
    for e in page['entities']:
        if e.get('anchor'):e['anchor']['layout_revision']=rev
    event=page['entities'][-1];event.update(provenance=dict(origin='manual_integration',integration_id='rid'),observed_position=dict(bbox=[.31,.205,.39,.225]),revision_ids=['rid'])
    image=tmp_path/'image.png';image.write_bytes(b'fixture image');sha=file_digest(image)
    proof=dict(lot='L',page_ref='ref',scope='column',index=0,source_digest=SOURCE,layout_revision=rev,page_revision='prior',row_id='row',verified_date_entity_ids=['date'],anchor=dict(line_ids=['r'],word_indices=[2]),ocr_words=[layout['words'][1]],ocr_bbox=[30,20,40,23],raw_ocr='bad',printed_date='2024-01-01',printed_clock='08:00',printed_direction='E',image_file=image.name,image_sha256=sha,admission='VISUAL_EXACT_MISSING',proof_ok=True,source_geometry_ok=True)
    ledger=tmp_path/'verified.json';ledger.write_text(json.dumps(dict(schema='nursind.general_format_visual_evidence_cohort.v1',records=[proof])))
    lsha=file_digest(ledger);visual=VisualReceipts(ledger,lsha,tmp_path)
    monkeypatch.setattr(visual,'_geometry',lambda *a:layout)
    vp={k:proof[k] for k in ('scope','index','layout_revision','raw_ocr','ocr_words','ocr_bbox','printed_date','printed_clock','printed_direction','image_file','image_sha256')};vp.update(ledger=ledger.name,ledger_sha256=lsha)
    payload=dict(action='CREATE',source_digest=SOURCE,page_ref='ref',revision='prior',revision_id='rid',visual_proof=vp,changes=dict(date='2024-01-01',time='08:00',direction='E',row_id='row',position=event['observed_position']))
    page['entity_revisions']=[dict(payload,status='active',conflict_reasons=[],effective_entity_id='old')]
    source=dict(id=fingerprint(['L','ref','history',payload]),lot='L',ref='ref',kind='history',origin='manual',active=1,payload=payload)
    return visual,layout,page,candidate,source


def classify(v,l,p,c,s,detached=()):return v.classify('L','ref',l,p,c,[s],detached)


def rekey(s):s['id']=fingerprint(['L','ref','history',s['payload']])


def test_exact_visual_source_receipt_covered(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);assert classify(v,l,p,c,s)['disposition']=='EXACT_VISUAL_RECEIPT_COVERED'


def test_changed_proof_holds_even_with_canonical_source_id(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);s['payload']['visual_proof']['raw_ocr']='changed';rekey(s)
    assert classify(v,l,p,c,s)['reason']=='visual_receipt_payload_changed'


def test_changed_candidate_date_and_box_hold(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);c['date']='2024-01-02'
    assert classify(v,l,p,c,s)['reason']=='visual_candidate_value_conflict'
    c['date']='2024-01-01';c['bbox']=[29,20,40,23]
    assert classify(v,l,p,c,s)['reason']=='visual_candidate_bbox_changed'


def test_larger_candidate_group_not_suppressed(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);c['word_indices']=[2,3];c['bbox']=[30,20,60,23]
    assert classify(v,l,p,c,s)['reason']=='visual_candidate_extra_unverified_tokens'


def test_changed_effective_event_or_revoked_source_hold(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);p['entities'][-1]['value']['event_time_hhmm']='09:00'
    assert classify(v,l,p,c,s)['reason']=='visual_effective_event_changed'
    p['entities'][-1]['value']['event_time_hhmm']='08:00';s['active']=0
    assert classify(v,l,p,c,s)['reason']=='visual_source_identity_or_detachment'
    s['active']=1
    assert classify(v,l,p,c,s,[s['id']])['reason']=='visual_source_identity_or_detachment'


def test_duplicate_same_literal_different_row_keeps_exact_occurrence(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);other=deepcopy(p['entities'][-1]);other.update(id='other_event',parent_id='other_row',anchor=dict(layout_revision=fingerprint(l),word_indices=[4],boxes=[[.3,.4,.4,.43]],line_ids=['s']))
    p['entities'].append(other)
    assert classify(v,l,p,c,s)['covered']
    # A same-row duplicate without a physical anchor is ambiguous.
    other['parent_id']='row';other['anchor']['word_indices']=[]
    assert classify(v,l,p,c,s)['reason']=='visual_unbound_duplicate_same_row'


def test_position_changed_without_token_attachment_hold(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch);position=dict(bbox=[.51,.205,.59,.225])
    s['payload']['changes']['position']=position;rekey(s);p['entity_revisions'][0]['changes']['position']=position;p['entities'][-1]['observed_position']=position
    assert classify(v,l,p,c,s)['reason']=='visual_position_not_exact_token_set'


def test_duplicate_source_receipts_hold(tmp_path,monkeypatch):
    v,l,p,c,s=setup(tmp_path,monkeypatch)
    assert v.classify('L','ref',l,p,c,[s,s])['reason']=='visual_source_not_unique'
