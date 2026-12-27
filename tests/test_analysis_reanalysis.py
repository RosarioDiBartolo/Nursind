from collections import Counter
from copy import deepcopy

from core.pipeline.fingerprints import fingerprint
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.analysis_reanalysis import reanalyze_iteration
from test_analysis_expectations import page_fixture


def seal_fixture(*,missing=False,existing=False):
    p=page_fixture()
    geom=p['geometry'];layout=p['integration_context']['spatial_context']
    g=dict(gap_id='gap:test',type='ocr_quality',status='OPEN',reason='low_confidence_attendance_token',
        anchor=dict(layout_revision=geom['layout_revision'],line_ids=['r3'],word_indices=[2],
                    boxes=[[90/400,60/200,110/400,68/200]],method='tokens'))
    p['gaps']=[g]
    if existing:
        p['entities'].append(dict(id='event:old',type='event',parent_id='row-r3',value=dict(event_ts='2024-01-03 07:55:00',
          event_time_hhmm='07:55',event_kind='E',pairing_status='READY'),anchor=deepcopy(g['anchor'])))
    trace=evaluate_page(p,p)
    c=next(c for c in trace['candidates'] if c['word_indices']==[2] and c['kind']=='suspected_unrecognized_punch')
    s=next(s for s in trace['searches'] if s['kind']=='expected_punch_lane' and c['candidate_id'] in s['candidate_ids'])
    box=c['bbox']
    if missing:
        s['kind']='hypothesized_missing_row';s['row_id']=None;s['line_id']=None;s['expected_date']='2024-01-03'
    request=dict(request_id='request:1',source_digest=trace['identity']['source_digest'],layout_revision=geom['layout_revision'],bbox=box,
        word_indices=[2],search_ids=[s['search_id']],candidate_ids=[c['candidate_id']],gap_ids=['gap:test'])
    items=[]
    for field in ('identity','geometry','confidence','hypotheses','searches','observed_tokens','stop_reasons'):
        items.append((field,trace[field]))
    for field in ('candidates','gaps'):
        items.extend((field,item) for item in trace[field])
    items.append(('recovery_request',request))
    evidences=sorted({fingerprint([k,v]) for k,v in items})
    summary=dict(candidate_count=len(trace['candidates']),gap_count=len(trace['gaps']),recovery_request_count=1,
                 search_counts=dict(Counter(s['status'] for s in trace['searches'])))
    pred=dict(document='doc',parsed_sha256=trace['identity']['parsed_sha256'],sources_sha256='1'*64,ready_sha256='2'*64,lot_manifest_sha256='3'*64)
    identity=dict(source_digest=trace['identity']['source_digest'],layout_revision=geom['layout_revision'],page_sha=fingerprint(p),predecessor=pred)
    prior=dict(job_id='job',lot='lot',ref='p',iteration=1,summary=summary,evidence_ids=evidences,
               output_digest=fingerprint(dict(summary=summary,evidence_ids=evidences)),predecessor=pred,recovery_requests=[request])
    r=dict(lot='lot',page_ref='p',**identity,receipt_sha256='4'*64,file_sha256='5'*64,
        trace=dict(job_id='job',iteration=1,output_digest=prior['output_digest'],request_sha256=fingerprint(request)),
        region=dict(bbox=[box[0]*400,box[1]*200,box[2]*400,box[3]*200],bbox_normalized=box,word_indices=[2]),
        expected_gaps=[dict(gap_id='gap:test',gap_sha256=fingerprint(g))],publication='none',
        evidence=dict(suggested_event=dict(date='2024-01-03',time='07:55',direction='E'),proof_status='CORRELATED_OCR_ONLY'))
    att=dict(schema='nursind.analysis_visual_attestation.v1',receipt_sha256=r['receipt_sha256'],
        identity=dict(**identity,lot='lot',ref='p'),source_pdf_sha256=identity['source_digest'],prior_output_digest=prior['output_digest'],
        request_id=request['request_id'],region_bbox=box,word_indices=[2],crop_image_sha256='6'*64,
        complete_region_visual_inspection=True,unreadable=False,clipped=False,
        orientation_proof=dict(source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],crop_image_sha256='6'*64,rotation_ccw=0,mapping_verified=True),
        review_kind='INDEPENDENT_VISUAL',outcome='EVENTS',all_visible_punches_transcribed=True,
        observations=[dict(kind='CLOCK',printed_literal='E0755',bbox=box,word_indices=[2])])
    if missing:att.update(row_bbox=box,date_proof=dict(printed_full_date='03/01/2024',date_bbox=box,printed_weekday='ME'))
    return p,trace,identity,prior,r,att,c['candidate_id']


def run(f,*,att=False,verified=True,previous=None):
    p,trace,identity,prior,r,a,cid=f
    return reanalyze_iteration(trace,[r],current_page=p,current_identity=identity,prior_iteration=prior,
        verified_receipt_digests={r['receipt_sha256']:fingerprint(r)} if verified else {},
        trusted_attestations={fingerprint(a):a} if att else {},previous_reanalysis=previous,previous_reanalysis_sha256=previous.get('output_digest') if previous else None)


def test_correlated_ocr_proposal_only_and_no_canonical_changes():
    f=seal_fixture();before=fingerprint(f[0]);r=run(f)
    assert r['receipt_decisions'][0]['status']=='PROPOSAL_NEEDS_INDEPENDENT_PROOF'
    assert r['gap_transitions'][0]['proposed_transition']=='UNCHANGED_PENDING_INDEPENDENT_PROOF'
    assert r['coverage_comparison']['canonical_coverage_changed'] is False
    assert fingerprint(f[0])==before and r['canonical_changes']==0


def test_independent_explicit_clock_reanalysis_with_exact_gap_no_closure():
    f=seal_fixture();r=run(f,att=True)
    assert r['receipt_decisions'][0]['status']=='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY'
    clock=next(i for i in r['derived_hypotheses'] if i['kind']=='CLOCK_OCCURRENCE')
    assert (clock['date'],clock['time'],clock['direction'])==('2024-01-03','07:55','E')
    assert clock['status']=='NEW_OCCURRENCE_VERIFIED_PENDING_APPLY'
    assert r['gap_transitions'][0]['canonical_status']=='OPEN'
    assert r['gap_transitions'][0]['proposed_transition']=='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY'
    assert r['coverage_complete'] is False


def test_receipt_must_be_verified_and_request_lineage_exact():
    f=seal_fixture();assert run(f,verified=False)['receipt_decisions'][0]['reason']=='receipt_unverified_or_conflicting'
    f[4]['trace']['output_digest']='a'*64
    assert run(f)['receipt_decisions'][0]['reason']=='receipt_iteration_changed'


def test_stale_page_predecessor_and_trace_tamper_hold():
    f=seal_fixture();f[2]['predecessor']=dict(f[2]['predecessor'],sources_sha256='7'*64)
    assert run(f)['status']=='HOLD'
    f=seal_fixture();f[1]['candidates'].pop()
    assert run(f)['status']=='HOLD'


def test_direction_cannot_be_inferred_from_ocr_or_lane():
    f=seal_fixture();f[5]['observations'][0]['printed_literal']='07:55'
    r=run(f,att=True);assert r['receipt_decisions'][0]['reason']=='clock_direction_or_time_not_explicit'
    assert not any(i['kind']=='CLOCK_OCCURRENCE'for i in r['derived_hypotheses'])


def test_physical_empty_requires_explicit_independent_blank_region():
    f=seal_fixture();f[5].update(outcome='PHYSICAL_EMPTY',observations=[],blank_region=True)
    r=run(f,att=True);assert r['receipt_decisions'][0]['status']=='PHYSICAL_EMPTY_VERIFIED_PENDING_APPLY'
    f[5]['blank_region']=False;assert run(f,att=True)['receipt_decisions'][0]['status']=='HOLD'


def test_existing_exact_occurrence_no_duplicate_and_blank_conflict():
    f=seal_fixture(existing=True);r=run(f,att=True)
    assert next(i for i in r['derived_hypotheses'] if i['kind']=='CLOCK_OCCURRENCE')['status']=='EXISTING_PHYSICAL_OCCURRENCE'
    f[5].update(outcome='PHYSICAL_EMPTY',observations=[],blank_region=True)
    assert run(f,att=True)['receipt_decisions'][0]['reason']=='empty_conflicts_existing_event'


def test_missing_row_requires_independently_printed_date():
    f=seal_fixture(missing=True);r=run(f,att=True)
    assert any(i['kind']=='DAILY_ROW_AND_DATE' and i['date']=='2024-01-03' for i in r['derived_hypotheses'])
    f[5].pop('date_proof')
    assert run(f,att=True)['receipt_decisions'][0]['reason']=='date_not_independently_bound'


def test_attestation_wrong_page_or_crop_mapping_held():
    f=seal_fixture();f[5]['orientation_proof']['mapping_verified']=False
    assert run(f,att=True)['receipt_decisions'][0]['reason']=='attestation_source_transform'


def test_partial_observation_failure_rolls_back_accepted_hypotheses():
    f=seal_fixture()
    f[5]['observations'].append(dict(f[5]['observations'][0],printed_literal='invalid'))
    r=run(f,att=True)
    assert r['receipt_decisions'][0]['status']=='HOLD'
    assert not any(i['kind']=='CLOCK_OCCURRENCE' for i in r['derived_hypotheses'])


def test_previous_reanalysis_digest_chain_and_later_attestation():
    f=seal_fixture();one=run(f);two=run(f,att=True,previous=one)
    assert two['previous_reanalysis_digest']==one['output_digest']
    c=next(c for c in two['candidate_changes'] if c['candidate_id']==f[6])
    assert c['previous_state']=='HOLD_OR_PROPOSAL_PENDING' and c['next_state']=='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY'
    one['output_digest']='0'*64;assert run(f,att=True,previous=one)['status']=='HOLD'


def test_historical_receipt_only_proposal_not_independent_admission():
    f=seal_fixture();f[4].pop('trace')
    r=run(f);assert r['receipt_decisions'][0]['binding']=='HISTORICAL_PHYSICAL_MATCH_ONLY'
    assert run(f,att=True)['receipt_decisions'][0]['reason']=='attestation_not_unique_or_legacy_lineage'


def test_unresolved_without_ocr_reading_never_claims_empty():
    f=seal_fixture();f[4]['evidence']['suggested_event']=None
    r=run(f);d=r['receipt_decisions'][0]
    assert d['status']=='UNRESOLVED_RECOVERY' and r['searches'][0]['observed_bbox'] is None
    assert any(h['kind']=='REGION_READ_UNRESOLVED' for h in r['derived_hypotheses'])
    assert not any(h['kind']=='PHYSICAL_EMPTY_REGION' for h in r['derived_hypotheses'])


def test_missing_row_month_header_needs_literal_and_sealed_image():
    f=seal_fixture(missing=True);box=f[5]['row_bbox']
    f[5]['date_proof']=dict(printed_period='2024-01',printed_period_literal='GENNAIO 2024',period_image_sha256='8'*64,
                           period_bbox=[.1,.01,.3,.04],printed_day=3,printed_weekday='ME',date_bbox=box)
    assert run(f,att=True)['receipt_decisions'][0]['status']=='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY'
    f[5]['date_proof']['printed_period_literal']='FEBBRAIO 2024'
    assert run(f,att=True)['receipt_decisions'][0]['reason']=='printed_date_conflict'


def test_two_receipts_conflicting_evidence_remains_held():
    p,trace,identity,prior,r,a,cid=seal_fixture()
    r2=deepcopy(r);r2['receipt_sha256']='7'*64
    a2=deepcopy(a);a2.update(receipt_sha256=r2['receipt_sha256'],outcome='PHYSICAL_EMPTY',observations=[],blank_region=True)
    out=reanalyze_iteration(trace,[r,r2],current_page=p,current_identity=identity,prior_iteration=prior,
        verified_receipt_digests={r['receipt_sha256']:fingerprint(r),r2['receipt_sha256']:fingerprint(r2)},
        trusted_attestations={fingerprint(a):a,fingerprint(a2):a2})
    assert next(x for x in out['candidate_changes'] if x['candidate_id']==cid)['next_state']=='HOLD_OR_PROPOSAL_PENDING'
    assert out['gap_transition_rollup'][0]['proposed_transition']=='HOLD_MULTIPLE_RECEIPT_EVIDENCE'
