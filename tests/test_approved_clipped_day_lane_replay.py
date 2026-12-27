import copy
from hashlib import sha256
import json
from core.pipeline.fingerprints import fingerprint
from core.tools.clipped_day_lane_salvage import propose
from core.tools.approved_clipped_day_lane_replay import approved_rows, load_approved, SCHEMA
import pytest
from test_clipped_day_lane_salvage import layout


def fixture():
    p=layout();p['page_no']=2
    for i,w in enumerate(p['words']):w['word_index']=i
    for i,l in enumerate(p['lines']):l['line_id']=f'p2_l{i+1}'
    result=propose(p); c=result['explicit_candidates'][0];lot='B1/lot';ref='source#p2';source='1'*64;detail='2'*64;lr=fingerprint(p)
    cid=fingerprint(['clipped-day-lane-parser-v1',lot,ref,source,lr,c['clock_word'],c['day_word'],c['date'],c['time'],c['direction']]);c=dict(c,candidate_occurrence_id=cid,admission='INDEPENDENT_VISUAL_EXACT_APPROVED',proof_id='3'*64,proof_sha256='4'*64)
    page=dict(lot=lot,ref=ref,source_digest=source,detail_sha256=detail,layout_revision=lr,page_no=2,candidate_operations=[c]);kwargs=dict(lot=lot,ref=ref,source_digest=source,detail_sha256=detail,baseline_rows=[])
    return p,page,kwargs


def test_exact_approved_only_local_anchor():
    p,page,kw=fixture(); rows=approved_rows(p,page,**kw);assert len(rows)==1 and len(rows[0].events)==1
    e=rows[0].events[0];c=page['candidate_operations'][0]
    assert e.line.words[e.source_word_start]['word_index']==c['clock_word'] and e.source_word_start==e.source_word_end
    assert e.source_word_start!=c['clock_word'] and e.event_raw==c['clock_raw'] and e.event_time_hhmm==c['time']
    assert str(rows[0].printed_date)==c['date'];assert e.event_kind==c['direction']


def test_no_inferred_or_helper_only_operations():
    p,page,kw=fixture();c=page['candidate_operations'][0];c['admission']='HOLD_PENDING_INDEPENDENT_PDF_PROOF'
    with pytest.raises(ValueError,match='missing_independent_proof'):approved_rows(p,page,**kw)
    p,page,kw=fixture();page['candidate_operations'][0]['time']='03:11'
    with pytest.raises(ValueError,match='candidate_shadow_mismatch'):approved_rows(p,page,**kw)
    p,page,kw=fixture();page['candidate_operations'].append(copy.deepcopy(page['candidate_operations'][0]))
    with pytest.raises(ValueError,match='candidate_id_mismatch'):approved_rows(p,page,**kw)


def test_no_stale_or_existing_rows():
    p,page,kw=fixture();kw['baseline_rows']=[object()]
    with pytest.raises(ValueError,match='baseline_rows_present'):approved_rows(p,page,**kw)
    p,page,kw=fixture();kw['detail_sha256']='5'*64
    with pytest.raises(ValueError,match='page_preimage_mismatch'):approved_rows(p,page,**kw)
    p,page,kw=fixture();p['words'][0]['text']='changed'
    with pytest.raises(ValueError,match='layout_identity_mismatch'):approved_rows(p,page,**kw)


def test_sealed_approval_digest(tmp_path):
    _,page,_=fixture();a={'schema':SCHEMA,'publication':'NONE','approval_proof_sha256':'5'*64,'approved_occurrences':1,'records':[page]};p=tmp_path/'a.json';p.write_text(json.dumps(a));h=sha256(p.read_bytes()).hexdigest()
    assert load_approved(p,h)==a
    p.write_text(json.dumps(dict(a,approved_occurrences=2)))
    with pytest.raises(ValueError,match='approval_sha_mismatch'):load_approved(p,h)
    with pytest.raises(ValueError,match='approval_count_mismatch'):load_approved(p,sha256(p.read_bytes()).hexdigest())


def test_scope_requires_all_unselected_retained_and_no_replay_twice():
    from core.tools.approved_clipped_day_lane_replay import ScopedApprovedReplay
    p,page,kw=fixture();a={'schema':SCHEMA,'records':[page]};scope=ScopedApprovedReplay(a,lot=kw['lot'],source_doc_json='source',verified_preimages={kw['ref']:kw['detail_sha256']});doc={'layout':{'pages':[p]},'extraction':{'source_sha256':kw['source_digest']}};ctx={'source_doc_json':'source'}
    with pytest.raises(ValueError,match='unselected_page_not_exactly_retained'):scope.bind(doc,ctx,[1,2],{})
    scope.bind(doc,ctx,[1,2],{1:{}})
    with pytest.raises(ValueError,match='approved_pages_not_all_parsed'):scope.finish()
    with pytest.raises(ValueError,match='out_of_scope_or_duplicate_parse'):scope.choose(doc,p,'',1,None,[],None)
    scope.used.add(2);scope.finish()
    with pytest.raises(ValueError,match='out_of_scope_or_duplicate_parse'):scope.choose(doc,p,'',2,None,[],None)


def test_exact_old_period_and_gap_retention_not_relabel():
    from core.tools.approved_clipped_day_lane_replay import retain_approved_preimages
    p,approval,_=fixture();ref=approval['ref'];period={'id':'period:1','page_ref':ref,'type':'period','parent_id':ref,'value':{'year':2016,'month':2,'source':'text'},'provenance':{'origin':'parser','parser_version':'old'},'anchor':{'method':'old'}};gap={'gap_id':'g','integration_target':'g-target','status':'OPEN'}
    old={'page_ref':ref,'entities':[period],'gaps':[gap],'integration_context':{'spatial_context':p,'targets':{'g-target':{'kind':'period'}}}}
    approval['old_parsed_entities']={period['id']:sha256(json.dumps(period,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()}
    new=copy.deepcopy(old);new['entities'][0]['anchor']={'method':'new'};new['entities'][0]['provenance']['parser_version']='new';new['entities'][0]['value']['source']='movement_dates';new['gaps']=[]
    row={'id':'daily_row:r','page_ref':ref,'type':'daily_row','parent_id':ref,'value':{},'anchor':{},'provenance':{'origin':'parser'}};event={'id':'event:e','page_ref':ref,'type':'event','parent_id':row['id'],'value':{},'anchor':{},'provenance':{'origin':'parser'}};new['entities'] += [row,event]
    result=retain_approved_preimages(old,new,approval);assert next(e for e in result['entities'] if e['id']==period['id'])==period and result['gaps']==[gap]
    new['entities'][0]['value']['month']=3
    with pytest.raises(ValueError,match='old_period_changed'):retain_approved_preimages(old,new,approval)


def test_exact_visual_disproof_fixtures_never_authorized():
    from core.tools.approved_clipped_day_lane_replay import visual_candidate_approved
    # Synthetic counterparts of verified failure modes. Actual source-bound
    # evidence remains in the local diagnostic ledger, not the repository.
    fixture={
        'disproved_machine_agreement':[
            dict(candidate_date='2020-01-03',candidate_time='08:45',candidate_direction='E',visual_text='E08:15',verdict='HOLD_WRONG_MACHINE_VALUE'),
            dict(candidate_date='2020-01-04',candidate_time='09:54',candidate_direction='E',visual_text='E07:54',verdict='HOLD_WRONG_MACHINE_VALUE'),
        ],
        'regional_direction_disagreement':dict(fresh_readings=['U13:30','D13:30'],printed_direction='U',printed_time='13:30',printed_date='2020-01-05',status='VERIFIED_PROPOSAL_ONLY_NO_ADMISSION'),
    }
    assert len(fixture['disproved_machine_agreement'])==2
    for p in fixture['disproved_machine_agreement']:
        c={'date':p['candidate_date'],'time':p['candidate_time'],'direction':p['candidate_direction']}
        assert not visual_candidate_approved(p,c)
        assert not visual_candidate_approved(dict(p,verdict='VISUAL_EXACT_MISSING'),c) # false status cannot override printed text
    r=fixture['regional_direction_disagreement'];assert r['fresh_readings']==['U13:30','D13:30']
    assert r['printed_direction']=='U' and r['printed_time']=='13:30' and r['status']=='VERIFIED_PROPOSAL_ONLY_NO_ADMISSION'
    # Independent visual exact read is not vetoed by mere algorithm disagreement.
    visual=dict(verdict='VISUAL_EXACT_MISSING',visual_text='U13:30',candidate_date=r['printed_date'],candidate_time='13:30',candidate_direction='U',ocr_consensus=False)
    assert visual_candidate_approved(visual,dict(date=r['printed_date'],time='13:30',direction='U'))
    # Fresh regional lineage still unimplemented; this is not an approval plan.
    assert 'admission' not in r
