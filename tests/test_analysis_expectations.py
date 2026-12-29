from copy import deepcopy

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import geometry, item_box, normalize_box
from core.workspace import analysis_expectations as expectations
from core.workspace.expected_punch_gaps import producer
from test_expected_punch_region import fixture as layout_fixture

SOURCE='a'*64


def page_fixture(token='ABXZ',confidence=99):
    layout,evidence=layout_fixture(token,confidence=confidence)
    layout['rotation_ccw']=None
    geom=geometry(layout);rev=geom['layout_revision']
    evidence.update(source_digest=SOURCE,layout_revision=rev)
    entities=[]
    for r in evidence['row_date_evidence']:
        line=r['line_id'];words=[w for w in layout['words'] if w['line_id']==line];ids=[w['word_index'] for w in words]
        anchor=dict(layout_revision=rev,line_ids=[line],word_indices=ids,boxes=[normalize_box(item_box(w),geom)for w in words],method='tokens')
        entities.append(dict(id='row-'+line,type='daily_row',anchor=anchor,value={}))
        entities.append(dict(id='date-'+line,type='date',parent_id='row-'+line,
            anchor=dict(layout_revision=rev,line_ids=[line],word_indices=r['word_indices'],boxes=[normalize_box(r['bbox'],geom)],method='tokens'),
            value=dict(date=r['date'])))
    return dict(page_ref='p',geometry=geom,quality={},diagnostics=evidence,
                integration_context=dict(revision='base',page=dict(source_digest=SOURCE),spatial_context=layout),entities=entities,gaps=[])


def test_positive_candidate_and_all_observed_row_traces():
    p=page_fixture();before=fingerprint(p)
    report=expectations.evaluate_page(p,p)
    assert report['status']=='ANALYZED_FROZEN_EVIDENCE' and fingerprint(p)==before
    assert {s['line_id'] for s in report['searches'] if s['kind']=='observed_daily_row'}=={'r1','r2','r3','r4'}
    assert any(s['status']=='UNRESOLVED_GEOMETRY_CANDIDATE' and s['word_indices']==[2] for s in report['searches'])
    assert any(c['kind']=='suspected_unrecognized_punch' and c['word_indices']==[2] for c in report['candidates'])
    for s in report['searches']:
        for k in ('expected_bbox','search_bbox','observed_bbox','recovery_bbox'):
            if s[k]:assert all(0<=v<=1 for v in s[k])
    assert report['confidence']['coverage']['confidence'] is None


def test_empty_region_never_asserts_empty():
    p=page_fixture()
    # Make the U lane contain no token, preserving canonical source identity.
    layout=p['integration_context']['spatial_context'];layout['words']=[w for w in layout['words'] if w['word_index']!=5]
    rev=fingerprint(layout);p['geometry']['layout_revision']=rev;p['diagnostics']['layout_revision']=rev
    for e in p['entities']:
        e['anchor']['layout_revision']=rev
        if 5 in e['anchor']['word_indices']:
            i=e['anchor']['word_indices'].index(5);e['anchor']['word_indices'].pop(i);e['anchor']['boxes'].pop(i)
    r=expectations.evaluate_page(p,p)
    assert any(s['status']=='NO_TOKEN_FOUND_IN_FROZEN_OCR' and s['line_id']=='r3' for s in r['searches'])
    assert r['confidence']['coverage']['verified_empty_regions']==0
    assert not any(s['status']=='VERIFIED_EMPTY' for s in r['searches'])


def test_exclusion_and_ocr_role_are_not_clock_extraction():
    p=page_fixture('ABXZ',confidence=20)
    r=expectations.evaluate_page(p,p)
    row=next(s for s in r['searches']if s['kind']=='observed_daily_row'and s['line_id']=='r3')
    assert any(x['word_index']==4 and x['role']=='ABSENCE_LABEL' for x in r['observed_tokens'])
    assert any(x['word_index']==2 and x['ocr_policy'] for x in r['observed_tokens'])
    assert any(4 in s['excluded_word_indices'] for s in r['searches'] if s['kind']=='expected_punch_lane' and s['line_id']=='r3')
    assert r['confidence']['ocr']['low_count']==1
    assert r['confidence']['semantic']['status']=='DIAGNOSTIC_ONLY'


def test_stale_source_holds_without_search():
    p=page_fixture();e=deepcopy(p);e['integration_context']['page']['source_digest']='b'*64
    r=expectations.evaluate_page(p,e);assert r['status']=='HOLD_UNBOUND_LAYOUT' and not r['searches']


def test_stale_evidence_holds():
    p=page_fixture();p['diagnostics']['layout_revision']='wrong'
    r=expectations.evaluate_page(p,p);assert r['status']=='HOLD_UNBOUND_PARSER_EVIDENCE' and not r['searches']


def test_unbound_row_and_no_lanes_traced_without_guesses():
    p=page_fixture();p['diagnostics']['columns']=[];p['diagnostics']['punches']=[]
    r=expectations.evaluate_page(p,p)
    assert any(s['kind']=='expected_punch_lane'and s['status']=='NOT_SEARCHED' for s in r['searches'])
    assert not r['hypotheses']['columns']


def test_frozen_empty_census_requires_source_producer_seal(monkeypatch):
    p=page_fixture();layout=p['integration_context']['spatial_context']
    proof=dict(status='SHADOW',complete_candidates=True,producer=producer(),source_digest=SOURCE,
               layout_revision=fingerprint(layout),effective_page_sha256=fingerprint(p),parsed_sha256=fingerprint(p),
               candidate_count=0,candidate_sha256=fingerprint([]))
    monkeypatch.setattr(expectations.geometry_detector,'detect',lambda *_a,**_k: (_ for _ in ()).throw(AssertionError('unexpected recompute')))
    r=expectations.evaluate_page(p,p,frozen_candidates=[],frozen_census_status=proof)
    assert r['geometry_candidates_origin']=='EXACT_COMPLETE_FROZEN_CENSUS' and r['searches']
    assert r['confidence']['coverage']['status']=='NOT_MEASURED'
    monkeypatch.undo()
    proof['producer']='stale'
    assert expectations.evaluate_page(p,p,frozen_candidates=[],frozen_census_status=proof)['geometry_candidates_origin']=='RECOMPUTED_EXISTING_DETECTOR'


def test_invalid_checkpoint_holds_and_no_candidates():
    p=page_fixture()
    r=expectations.evaluate_page(p,p,checkpoint_sha256='invalid')
    assert r['status']=='HOLD_UNBOUND_CHECKPOINT' and not r['searches']


def test_layout_inventory_without_parser_or_invented_days(monkeypatch):
    p = page_fixture()
    p['entities'] = []
    p['diagnostics'] = dict(source_digest=SOURCE, layout_revision=p['geometry']['layout_revision'])
    before = fingerprint(p)
    def reject_projection(_):
        raise AssertionError('unexpected projection')
    monkeypatch.setattr(expectations, 'detect_missing_rows', reject_projection)
    r = expectations.evaluate_page(p, p, physical_inventory=True)
    assert fingerprint(p) == before
    rows = r['hypotheses']['rows']
    assert {row['line_id'] for row in rows} == {'header', 'r3', 'r4'}
    assert all(row['date_status'] == 'UNKNOWN' and row['resolved_date'] is None for row in rows)
    assert all(row['search_status'] == 'NOT_SEARCHED' and row['reasons'] == ['ROW_DATE_UNBOUND'] for row in rows)
    assert len({row['physical_row_id'] for row in rows}) == 3
    assert r['confidence']['semantic']['lane_searches'] == 0
    assert r['confidence']['coverage']['status'] == 'NOT_MEASURED'
    assert all(s['search_bbox'] is None for s in r['searches'] if s['kind'] == 'expected_punch_lane')
    assert len(r['observed_tokens']) == 8


def test_inventory_repeated_date_and_unlocated_event():
    p = page_fixture()
    p['diagnostics']['row_date_evidence'][1]['date'] = '2024-01-03'
    next(e for e in p['entities'] if e['id'] == 'date-r4')['value']['date'] = '2024-01-03'
    p['entities'].append(dict(type='event', id='integration', parent_id='row-r4',
                              anchor=dict(method='none', boxes=[]), value={}))
    baseline = expectations.evaluate_page(p, p, physical_inventory=False)
    r = expectations.evaluate_page(p, p, physical_inventory=True)
    assert r['candidates'] == baseline['candidates']
    assert r['confidence']['semantic']['distinct_dates'] == 1
    assert r['confidence']['semantic']['observed_rows'] == 3
    assert r['confidence']['semantic']['bound_rows'] == 2
    assert r['confidence']['semantic']['lane_searches'] == 4
    assert [x['entity_id'] for x in r['unlocated_events']] == ['integration']
    rows = {x['line_id']: x for x in r['hypotheses']['rows']}
    assert rows['r3']['physical_row_id'] != rows['r4']['physical_row_id']
    assert rows['r1']['row_status'] == 'EVIDENCE_ONLY' and rows['r1']['physical_row_id'] is None
    assert rows['r4']['search_status'] == 'SEARCHED' and not rows['r4']['anchored_event_ids']
    assert 'header' not in {x['line_id'] for x in baseline['hypotheses']['rows']}


def test_inventory_no_supported_lanes_and_stale_layout():
    p = page_fixture()
    p['diagnostics'].update(columns=[], punches=[])
    r = expectations.evaluate_page(p, p, physical_inventory=True)
    assert r['confidence']['semantic']['lane_searches'] == 0
    assert [x['reasons'] for x in r['hypotheses']['rows'] if x['date_bound']] == [['NO_SUPPORTED_LANES']] * 2
    p['integration_context']['spatial_context']['words'][0]['line_id'] = 'different'
    held = expectations.evaluate_page(p, p, physical_inventory=True)
    assert held['status'] == 'HOLD_UNBOUND_LAYOUT' and not held['searches']
