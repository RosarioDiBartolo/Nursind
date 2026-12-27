from collections import Counter
from copy import deepcopy

import pytest

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import normalize_box,item_box
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.analysis_iteration_controller import (
    start_controller,advance_controller,virtual_projection,OPEN,
)
from test_analysis_reanalysis import seal_fixture
from test_expected_punch_region import word


def start(f,**budgets):
    p,trace,identity,prior,r,a,cid=f
    return start_controller(p,p,trace,prior,identity,**budgets)


def advance(state,f,*,att=True,receipt=None,attestation=None):
    p,trace,identity,prior,r,a,cid=f;r=receipt or r;a=attestation or a
    return advance_controller(state,expected_state_sha256=state['state_sha256'],parsed_page=p,effective_page=p,
        current_identity=identity,recovery_receipts=[r],verified_receipt_digests={r['receipt_sha256']:fingerprint(r)},
        trusted_attestations={fingerprint(a):a} if att else {})


def test_one_pass_virtual_clock_is_recomputed_and_original_immutable():
    f=seal_fixture();before=fingerprint(f[0]);state=start(f)
    next_state=advance(state,f)
    assert next_state['stop_reason']=='NO_NEW_ELIGIBLE_REGION'
    assert len(next_state['virtual_clocks'])==1 and next_state['canonical_changes']==0
    projection=virtual_projection(next_state,f[0],f[0],f[2])
    assert len(projection['projected_effective']['entities'])==len(f[0]['entities'])+1
    assert projection['projected_effective']['entities'][-1]['analysis_virtual'] is True
    assert next_state['history'][0]['candidate_comparison']['after'].get('COVERED_IN_VIEW')==1
    assert fingerprint(f[0])==before and not state['virtual_clocks']


def test_ocr_only_no_admissible_improvement_stops():
    f=seal_fixture();s=advance(start(f),f,att=False)
    assert s['stop_reason']=='NO_NEW_ADMISSIBLE_EVIDENCE' and not s['virtual_clocks']
    assert s['history'][0]['receipt_decisions'][0]['status']=='PROPOSAL_NEEDS_INDEPENDENT_PROOF'


def test_invalid_attestation_holds_without_virtual_change():
    f=seal_fixture();f[5]['observations'][0]['printed_literal']='07:55'
    s=advance(start(f),f)
    assert s['stop_reason']=='HOLD' and not s['virtual_clocks']


def test_state_seal_and_canonical_mutation_refused():
    f=seal_fixture();s=start(f);copy=deepcopy(s);copy['passes']=8
    with pytest.raises(ValueError,match='controller_state_seal'):advance(copy,f)
    f[0]['entities'][0]['value']['changed']=True
    with pytest.raises(ValueError,match='canonical_page_changed'):advance(s,f)


def missing_fixture():
    p,_,_,_,r,a,_=seal_fixture(missing=True)
    layout=p['integration_context']['spatial_context'];geom=p['geometry'];ev=p['diagnostics']
    # r3 is not represented in canonical entities, but frozen raw row/date
    # evidence and surrounding printed peer columns survive.
    p['entities']=[e for e in p['entities'] if e['id'] not in ('row-r3','date-r3')]
    layout['words'] += [word(50,'05',5,100,w=8,line='r5'),word(51,'E0750',90,100,line='r5'),word(52,'U1400',140,100,line='r5')]
    ev['row_date_evidence'].append(dict(line_id='r5',line_no=5,date='2024-01-05',bbox=[5,100,13,108],word_indices=[50]))
    ev['punches'] += [dict(line_id='r5',direction=di,status='matched',bbox=[x,100,x+20,108],source_origin='layout_explicit')for di,x in [('E',90),('U',140)]]
    rev=fingerprint(layout);geom['layout_revision']=rev;ev['layout_revision']=rev
    for e in p['entities']:
        if e.get('anchor'):e['anchor']['layout_revision']=rev
    p['gaps'][0]['anchor']['layout_revision']=rev
    row_box=[.01,.3,.45,.34]
    trace=evaluate_page(p,p)
    c=next(c for c in trace['candidates']if c.get('word_indices')==[2] and c['kind']=='suspected_unrecognized_punch')
    sid='prior-missing-row'
    s=dict(search_id=sid,kind='hypothesized_missing_row',row_id=None,line_id=None,expected_date='2024-01-03',
           expected_bbox=row_box,search_bbox=row_box,recovery_bbox=row_box,recovery_bboxes=[row_box],word_indices=[1,2,5],
           gap_ids=['gap:test'],candidate_ids=[c['candidate_id']],status='UNRESOLVED_GEOMETRY_CANDIDATE')
    trace['searches'].append(s)
    req=dict(request_id='row-request',source_digest=trace['identity']['source_digest'],layout_revision=rev,bbox=row_box,
             word_indices=[1,2,5],search_ids=[sid],candidate_ids=[c['candidate_id']],gap_ids=['gap:test'])
    fields=('identity','geometry','confidence','hypotheses','searches','observed_tokens','stop_reasons')
    items=[(k,trace[k])for k in fields]+[(k,v)for k in ('candidates','gaps')for v in trace[k]]+[('recovery_request',req)]
    ids=sorted({fingerprint([k,v])for k,v in items})
    summary=dict(candidate_count=len(trace['candidates']),gap_count=len(trace['gaps']),recovery_request_count=1,
                 search_counts=dict(Counter(s['status']for s in trace['searches'])))
    pred=dict(document='doc',parsed_sha256=fingerprint(p),sources_sha256='1'*64,ready_sha256='2'*64,lot_manifest_sha256='3'*64)
    ident=dict(source_digest=trace['identity']['source_digest'],layout_revision=rev,page_sha=fingerprint(p),predecessor=pred)
    prior=dict(job_id='job',lot='lot',ref='p',iteration=1,summary=summary,evidence_ids=ids,
               output_digest=fingerprint(dict(summary=summary,evidence_ids=ids)),predecessor=pred,recovery_requests=[req])
    r=dict(r,**ident,trace=dict(job_id='job',iteration=1,output_digest=prior['output_digest'],request_sha256=fingerprint(req)),
           region=dict(bbox=[row_box[0]*400,row_box[1]*200,row_box[2]*400,row_box[3]*200],bbox_normalized=row_box,word_indices=[1,2,5]),
           expected_gaps=[dict(gap_id='gap:test',gap_sha256=fingerprint(p['gaps'][0]))])
    a.update(identity=dict(**ident,lot='lot',ref='p'),prior_output_digest=prior['output_digest'],request_id=req['request_id'],
             region_bbox=row_box,word_indices=[1,2,5],outcome='ROW',row_bbox=row_box,observations=[],
             date_proof=dict(printed_full_date='03/01/2024',date_bbox=[.0125,.3,.0225,.34],printed_weekday='ME'))
    a['orientation_proof']['layout_revision']=rev
    return p,trace,ident,prior,r,a,c['candidate_id']


def child_receipt(state,f,req,*,literal='E0755'):
    p,trace,ident,prior,r,a,cid=f;stage=state['lineage_archive'][-1]['lineage'];b=req['bbox']
    child=dict(r,receipt_sha256='9'*64,trace=dict(job_id=stage['job_id'],iteration=stage['iteration'],
               output_digest=stage['output_digest'],request_sha256=fingerprint(req)),
               request_id=req['request_id'],region=dict(bbox=[b[0]*400,b[1]*200,b[2]*400,b[3]*200],
                 bbox_normalized=b,word_indices=req['word_indices']),expected_gaps=[])
    att=dict(a,receipt_sha256=child['receipt_sha256'],prior_output_digest=stage['output_digest'],request_id=req['request_id'],
             region_bbox=b,word_indices=req['word_indices'],outcome='EVENTS',all_visible_punches_transcribed=True,
             observations=[dict(kind='CLOCK',printed_literal=literal,bbox=b,word_indices=[])],
             inherited_row_attestation_sha256=state['virtual_rows'][0]['attestation_sha256'],
             inherited_virtual_row_sha256=fingerprint(state['virtual_rows'][0]))
    return child,att


def test_new_independent_row_issues_child_regions_then_accepts_exact_clock():
    f=missing_fixture();before=fingerprint(f[0]);s=advance(start(f),f)
    assert s['status']==OPEN and len(s['virtual_rows'])==1 and len(s['virtual_clocks'])==0
    req=next(r for r in s['next_requests'] if r['kind']=='VIRTUAL_ROW_LANE')
    child,att=child_receipt(s,f,req)
    s2=advance(s,f,receipt=child,attestation=att)
    assert len(s2['virtual_clocks'])==1 and s2['virtual_clocks'][0]['row_id']==s['virtual_rows'][0]['virtual_row_id']
    assert s2['virtual_clocks'][0]['date']=='2024-01-03' and s2['passes']==2
    assert fingerprint(f[0])==before and s2['canonical_changes']==0
    assert s2['stop_reason']=='NO_NEW_ELIGIBLE_REGION'


def test_virtual_child_wrong_inherited_row_proof_stops():
    f=missing_fixture();s=advance(start(f),f);req=next(r for r in s['next_requests']if r['kind']=='VIRTUAL_ROW_LANE')
    child,att=child_receipt(s,f,req);att['inherited_virtual_row_sha256']='a'*64
    s2=advance(s,f,receipt=child,attestation=att)
    assert s2['stop_reason']=='HOLD' and not s2['virtual_clocks']


def test_repeated_receipt_stops_without_another_scan():
    f=missing_fixture();s=advance(start(f),f);assert s['status']==OPEN
    s2=advance(s,f)
    assert s2['stop_reason']=='REPEATED_REGION_OR_EVIDENCE' and len(s2['virtual_rows'])==1


def test_pass_budget_blocks_new_child_requests():
    f=missing_fixture();s=advance(start(f,max_passes=1),f)
    assert s['stop_reason']=='BUDGET_EXHAUSTED' and not s['next_requests']
    assert len(s['virtual_rows'])==1


def test_false_missing_row_cannot_duplicate_canonical_date():
    f=seal_fixture(missing=True);s=advance(start(f),f)
    assert s['stop_reason']=='HOLD' and not s['virtual_rows']


def test_blank_region_no_physical_punch_and_no_repeat():
    f=seal_fixture();f[5].update(outcome='PHYSICAL_EMPTY',observations=[],blank_region=True)
    s=advance(start(f),f)
    assert len(s['virtual_empty_regions'])==1 and not s['virtual_clocks'] and s['canonical_changes']==0
    assert s['stop_reason']=='NO_NEW_ELIGIBLE_REGION'
