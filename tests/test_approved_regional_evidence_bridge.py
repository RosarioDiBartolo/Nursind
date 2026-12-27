import copy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.tools.approved_regional_evidence_bridge import evidence_rows,verified_rows,attach_evidence,ORIGIN
from test_clipped_day_lane_salvage import layout


def seal(d,key):d[key]=fingerprint(d);return d


def fixture():
 p=layout();p['page_no']=2
 for i,w in enumerate(p['words']):w['word_index']=i
 for i,l in enumerate(p['lines']):l['line_id']=f'p2_l{i+1}'
 # day3 has a bare 13:57 in the original fixture, no printed U token.
 line=p['lines'][4];day,clock=line['word_indices'][1],line['word_indices'][3];w=p['words'][clock]; assert w['text']=='13:57'
 source='1'*64;ref='doc#p2';lot='B1/lot';page={'page_ref':ref,'page_record':{'source_digest':source},'entities':[]};layout_sha=fingerprint(p);page_sha=fingerprint(page);box=[w[k] for k in ('x0','y0','x1','y1')];i=dict(lot=lot,ref=ref,source_digest=source,page_no=2,layout_revision=layout_sha,page_sha=page_sha,word_indices=[clock],bbox=box,bbox_normalized=[box[0]/800,box[1]/500,box[2]/800,box[3]/500],predecessor={},roi_id='r');orientation=seal(dict(identity={k:i[k] for k in ('lot','ref','source_digest','page_no','layout_revision')},status='RASTER_EXACT_GEOMETRY_ZERO',rotation_ccw_resolved=0,pdf_rotation=90),'checksum')
 readings=[dict(variant='raw',text='U13:57'),dict(variant='contrast',text='D13:57')];r=seal(dict(strategy='LOCAL_OCR',status='PROPOSAL_REQUIRES_VISUAL_REVIEW',identity=i,orientation=orientation,evidence=dict(approval_required=True,raw_readings=readings),readings=readings,consumer=dict(plan_id='plan',control_attestation_id='frame',source_clip=box,clock_context=dict(printed_period='2016-02',printed_day_cell='03',day_word_index=day,line_id=line['line_id'],raw_candidate_text='13:57'))),'checksum');rawsha='2'*64;execution=seal(dict(publication='none',canonical_changes=0,plan_id='plan',receipts=[dict(checksum=r['checksum'],path='receipt.json')]),'id');v=seal(dict(publication='none',canonical_changes=0,plan_id='plan',execution_id=execution['id'],source_digest=source,before_after_page_sha=page_sha,source_frame_attestation_id='frame',physical_crop_contact_sha='crop',rows=[dict(finding_id='finding',receipt_checksum=r['checksum'],receipt_file_sha=rawsha,source_digest=source,page_no=2,layout_revision=layout_sha,word_indices=[clock],layout_bbox=box,classification='PHYSICALLY_VERIFIED_UNIQUE_LITERAL_MISSING_EFFECTIVE',current_same_page_ready_count=0,matching_same_employee_lot_ready_ids=[],admission='NONE',printed_date='2016-02-03',printed_direction='U',printed_time='13:57',visual_resolution='printed U; contrast D rejected',ocr_consensus=False,source_crop={'raster_sha256':'proof'})]),'id');return p,page,v,execution,{r['checksum']:(rawsha,r)}


def test_original_bare_marker_not_fabricated_and_disagreement_allowed():
 p,page,v,e,receipts=fixture();proof=evidence_rows(v,e,receipts,expected_validation_id=v['id'],expected_execution_id=e['id']);assert len(proof)==1 and not proof[0]['original_clock_had_direction'];assert proof[0]['fresh_readings'][1]['text']=='D13:57';rows,_=verified_rows(p,page,proof,baseline_rows=[]);event=rows[0].events[0];assert event.event_raw=='13:57' and event.event_kind=='U' and event.event_time_hhmm=='13:57' and event.source_origin==ORIGIN;assert event.line.words[event.source_word_start]['text']=='13:57';assert rows[0].printed_date.isoformat()=='2016-02-03'
 candidate={'entities':[{'type':'event','value':dict(source_origin=ORIGIN,source_line_id=event.line.line_id,source_event_ref=f'doc#p2:line={event.line.line_id}:w{event.source_word_start}',event_raw=event.event_raw,event_ts='2016-02-03 13:57:00',event_kind='U')}]};attach_evidence(candidate,p,proof);assert candidate['entities'][0]['value']['regional_ocr_evidence']==proof[0]


def test_tampered_receipt_visual_or_current_page_refused():
 p,page,v,e,receipts=fixture();bad=copy.deepcopy(receipts);next(iter(bad.values()))[1]['readings'][0]['text']='E13:57'
 with pytest.raises(ValueError,match='regional_receipt_changed'):evidence_rows(v,e,bad,expected_validation_id=v['id'],expected_execution_id=e['id'])
 proof=evidence_rows(v,e,receipts,expected_validation_id=v['id'],expected_execution_id=e['id']);page['page_record']['source_digest']='9'*64
 with pytest.raises(ValueError,match='current_page_preimage_changed'):verified_rows(p,page,proof,baseline_rows=[])


def test_no_visual_exact_proof_no_machine_only_admission():
 p,page,v,e,receipts=fixture();v['rows'][0]['classification']='OCR_CONSENSUS_ONLY';v.pop('id');seal(v,'id')
 with pytest.raises(ValueError,match='not_independently_verified_missing'):evidence_rows(v,e,receipts,expected_validation_id=v['id'],expected_execution_id=e['id'])
