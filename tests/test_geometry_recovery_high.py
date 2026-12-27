import json
import sqlite3
import zlib
import pytest
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace.expected_punch_gaps import materialize
from core.workspace.geometry_recovery import seal,build as default_build,policy as default_policy
from core.workspace.geometry_recovery_high import build,execute,allowlist,GATES,DECISION,TRIAGE_SCHEMA
from core.tools.expected_punch_effective_filter import Coverage
from test_geometry_recovery_runner import case


def fixture(tmp_path,*,raw='E19S5',family='MALFORMED_CLOCK_LIKE'):
    ws,cache,census,page,gaps,record,_,_=case(tmp_path,confidence=90,raw=raw)
    layout=page['integration_context']['spatial_context']
    layout['ocr_engine']='fixture'
    page['page_record']['page_kind']='events_table'
    page['diagnostics']=dict(signals=dict(native_text=False))
    rev=fingerprint(layout);page['geometry']['layout_revision']=rev
    for entity in page['entities']:
        if 'anchor' in entity:entity['anchor']['layout_revision']=rev
        elif entity['type']=='date':entity['anchor']=dict(layout_revision=rev,word_indices=[1],line_ids=['r'],boxes=[[.1,.2,.2,.23]])
    candidate=record['candidates'][0]['candidate']
    candidate['evidence']['lane'].update(left=40,right=70,x=55,kind='repeated_explicit_lane',peer_width=10,peer_lines=['a','b','c'])
    source=page['integration_context']['page']['source_digest'];page_sha=fingerprint(page);ref=page['page_ref']
    d=Coverage(layout,page,source,rev).classify(candidate)
    coords=[.5,.2,.6,.23];roi=fingerprint([ref,source,rev,coords,[3]])
    record.update(effective_page_sha256=page_sha,state='READY')
    record['candidates'][0].update(disposition=d,recovery=dict(roi_id=roi,plan_disposition='NEW_EXPECTED_ROI',prior_token_receipts=[],existing_roi_tasks=[],low_confidence_policy_tokens=[]))
    newgaps=materialize(page,record)
    with sqlite3.connect(ws) as conn:
        conn.execute('UPDATE pages SET payload=?',(json.dumps(page),))
        conn.execute('UPDATE detail_projection SET payload=?',(zlib.compress(json.dumps(dict(page=page)).encode()),))
    with sqlite3.connect(cache) as conn:conn.execute('UPDATE candidate_pages SET page_sha=?,gaps=?,count=?',(page_sha,json.dumps(newgaps),len(newgaps)))
    with sqlite3.connect(census) as conn:conn.execute('UPDATE page_results SET record=?',(json.dumps(record),))
    row=dict(lot='lot',ref=ref,source_digest=source,layout_revision=rev,effective_page_sha256=page_sha,state='READY',page_kind='events_table',source_method='OCR_FROZEN_ENGINE',
        roi_id=roi,raw=raw,confidence=90,family=family,time_hint=None,direction='E',direction_method='explicit_printed_prefix',printed_date='2024-01-01',line_id='r',word_indices=[3],bbox=[50,20,60,23],bbox_normalized=coords,
        rotation_ccw=0,peer_count=3,possible_direction='E',prior_token_count=0,existing_roi_count=0,low_policy_count=0,gates={k:True for k in GATES},row_id='row',date_entity_ids=['date'],same_tuple_ids=[],occupied_ids=[],decision=DECISION)
    triage=tmp_path/'triage.json'
    triage.write_text(json.dumps(seal(dict(schema=TRIAGE_SCHEMA,revision=7,provisional_candidates_not_verified=True,bounded_roi_recovery_pilot=[row],records=[row]))),encoding='utf-8')
    return ws,cache,census,triage


def test_separate_high_pilot_actual_crop_and_resume(tmp_path):
    ws,cache,census,triage=fixture(tmp_path)
    sha=file_digest(triage);p=default_policy()
    assert default_build(ws,cache,census,7)['counts']=={'HOLD_SEMANTIC':1}
    plan=build(ws,cache,census,triage,sha,7,limit=1)
    assert plan['counts']['queued']==1 and plan['tasks'][0]['identity']['mode']=='high_malformed_opt_in'
    calls=[]
    def reader(*args):
        calls.append(1)
        return [dict(variant='raw',text='E19:55',score=.99),dict(variant='contrast',text='E19:55',score=.99)]
    out=tmp_path/'out';before=file_digest(ws)
    report=execute(ws,cache,census,triage,sha,plan,out,reader=reader)
    assert report['counts']['new_reads']==1 and calls==[1]
    result=json.loads((out/report['regions'][0]['path']).read_bytes())
    assert result['proposal']['approval_required'] and result['proposal']['admission']=='HOLD_VISUAL_OR_INDEPENDENT_PROOF'
    assert execute(ws,cache,census,triage,sha,plan,out,reader=reader)['counts']['reused_checkpoint']==1
    assert calls==[1] and file_digest(ws)==before and p==default_policy()


def test_no_high_policy_for_valid_literal_or_alpha(tmp_path):
    ws,cache,census,triage=fixture(tmp_path,raw='E19:55')
    plan=build(ws,cache,census,triage,file_digest(triage),7)
    assert not plan['tasks'] and plan['counts']['HOLD_LITERAL_OR_NONCLOCK']==1


def test_allowlist_seal_and_limit(tmp_path):
    ws,cache,census,triage=fixture(tmp_path)
    with pytest.raises(ValueError,match='high_triage_seal_mismatch'):allowlist(triage,'bad',7)
    with pytest.raises(ValueError,match='invalid_high_pilot_limit'):build(ws,cache,census,triage,file_digest(triage),7,limit=31)
    plan=build(ws,cache,census,triage,file_digest(triage),7,limit=1)
    plan['tasks'][0]['candidate']['date']='2024-01-02'
    changed=seal({k:v for k,v in plan.items() if k!='checksum'})
    with pytest.raises(ValueError,match='high_plan_not_canonical'):
        execute(ws,cache,census,triage,file_digest(triage),changed,tmp_path/'out')
