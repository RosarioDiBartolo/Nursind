import copy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.tools.clipped_day_lane_salvage import propose
from core.tools.approved_visual_literal_replay import verified_rows,VisualLiteralReplay,SCHEMA
from test_clipped_day_lane_salvage import layout


def fixture():
    lay=layout();lay['page_no']=2
    for i,w in enumerate(lay['words']):w['word_index']=i
    for i,line in enumerate(lay['lines']):line['line_id']=f'p2_l{i+1}'
    c=propose(lay)['explicit_candidates'][0];ref='document#p2';source='1'*64;lr=fingerprint(lay);page_sha='2'*64;proof_sha='3'*64
    visual=dict(verdict='VISUAL_EXACT_MISSING',operation='PROPOSE_CREATE_POSITION_ONLY',visual_text=c['direction']+c['time'],candidate_date=c['date'],candidate_time=c['time'],candidate_direction=c['direction'],word_index=c['clock_word'],layout_word=c['clock_raw'],bbox=c['bbox'],ref=ref,source_digest=source,layout_revision=lr,effective_page_sha=page_sha,layout_rotation_ccw=lay.get('rotation_ccw'),printed_day=c['date'][-2:],attestation='independent source witness',raster_sha256='4'*64,visual_overlay_sha256='5'*64)
    context=dict(printed_period=c['date'][:7],printed_day_cell=c['day_raw'],explicit_target_marker=True,expected_direction=c['direction'],line_id=lay['lines'][c['line_index']]['line_id'],day_word_index=c['day_word'],raw_candidate_text=c['clock_raw'])
    ev=dict(visual=visual,context=context,proof_sha256=proof_sha);ev['evidence_id']=fingerprint(ev)
    page=dict(lot='lot',ref=ref,page_no=2,source_digest=source,layout_revision=lr,visual_page_sha=page_sha,approval_proof_sha256=proof_sha,detail_sha256='6'*64,candidate_operations=[ev])
    return lay,page


def test_literal_raw_anchor_and_lineage():
    layout,page=fixture();rows=verified_rows(layout,page,baseline_rows=[])
    event=rows[0].events[0];e=page['candidate_operations'][0];v=e['visual']
    assert event.line.words[event.source_word_start]['word_index']==v['word_index']
    assert event.event_raw==v['layout_word'] and event.event_kind==v['candidate_direction'] and event.event_time_hhmm==v['candidate_time']
    assert rows[0].printed_date.isoformat()==v['candidate_date']
    scope=VisualLiteralReplay(dict(schema=SCHEMA,records=[page]),lot='lot',source_doc_json='document',verified_preimages={page['ref']:page['detail_sha256']})
    candidate=dict(page_ref=page['ref'],integration_context={'spatial_context':layout},entities=[dict(type='event',value=dict(source_origin='layout_explicit',source_line_id=event.line.line_id,source_event_ref=f'document#p2:w{event.source_word_start}',event_raw=event.event_raw,event_ts=v['candidate_date']+' '+v['candidate_time']+':00',event_kind=event.event_kind))])
    assert scope.attach_evidence(candidate)['entities'][0]['value']['visual_literal_evidence']==e


@pytest.mark.parametrize('section,key,value,reason',[
 ('visual','verdict','HOLD_WRONG_MACHINE_VALUE','visual_binding_changed'),
 ('visual','visual_text','E00:00','visual_binding_changed'),
 ('context','printed_day_cell','99','printed_day_period_marker_changed'),
 ('context','explicit_target_marker',False,'printed_day_period_marker_changed'),
 ('visual','word_index',-1,'word_index_invalid')])
def test_reject_resealed_wrong_evidence(section,key,value,reason):
    layout,page=fixture();e=page['candidate_operations'][0];e[section][key]=value;e['evidence_id']=fingerprint({k:v for k,v in e.items() if k!='evidence_id'})
    with pytest.raises(ValueError,match=reason):verified_rows(layout,page,baseline_rows=[])


def test_reject_existing_rows_duplicate_and_stale_layout():
    layout,page=fixture()
    with pytest.raises(ValueError,match='baseline_rows_present'):verified_rows(layout,page,baseline_rows=[object()])
    with pytest.raises(ValueError,match='layout_identity_changed'):verified_rows(dict(layout,width=1),page,baseline_rows=[])
    page['candidate_operations'].append(copy.deepcopy(page['candidate_operations'][0]))
    with pytest.raises(ValueError,match='duplicate_physical_occurrence'):verified_rows(layout,page,baseline_rows=[])
