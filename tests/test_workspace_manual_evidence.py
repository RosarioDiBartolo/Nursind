"""Per-observation edits and exact OCR confirmation without blanket page closure."""
from copy import deepcopy
import pytest
from core.integration.ai_review_state import INPUT
from core.workspace.composition import Profile
from core.workspace.manual_evidence import gap_payload, apply_confirmations
from core.semantic.manual_gap_review import apply_page
from test_workspace import workspace
from test_manual_period import setup
from test_semantic_pipeline import REF


def test_manual_observation_correction_rejection_and_revoke(tmp_path):
    root=tmp_path/'lot'
    setup(root,observations=[dict(type='event',day=None,time='08:00',direction='E'),dict(type='event',day=None,time='18:00',direction='U')])
    original=(root/INPUT).read_bytes();ws=workspace(tmp_path);ws.import_lot('lot',root)
    before=ws.page('lot',REF); ai=next(s for s in before['sources'] if s['kind']=='ai')
    first,second=[d['observation_id'] for d in before['decisions'] if d.get('observation_id')]
    corrected=ws.edit_observation('lot',REF,first,'CORRECT',{'date':'2020-11-12','time':'08:03','direction':'E'},'Verified reading',expected=before['revision'])
    assert corrected['coverage']['represented_manual_override']==1 and corrected['coverage']['not_recovered']==1
    assert corrected['ready']==1 and corrected['page']['quality']['functional_state']=='REVIEW_REQUIRED'
    ident=next(e['id'] for e in corrected['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='08:03')
    edited=ws.edit_observation('lot',REF,first,'CORRECT',{'date':'2020-11-12','time':'08:04','direction':'E'},'Verified correction',expected=corrected['revision'])
    assert any(e['id']==ident and e['value']['event_time_hhmm']=='08:04' for e in edited['page']['entities'])
    rejected=ws.edit_observation('lot',REF,second,'REJECT',{},'Not a punch',expected=edited['revision'])
    assert rejected['coverage']['not_recovered']==0 and rejected['coverage']['dismissed_manual_observations']==1
    assert rejected['ready']==1 and ws.pages('lot')['summary']['ready_events']==1
    assert ws.page('lot',REF,Profile(manual=False))['coverage']['not_recovered']==2
    assert next(s for s in rejected['sources'] if s['kind']=='ai')==ai and (root/INPUT).read_bytes()==original
    reject_source=next(s for s in rejected['sources'] if s['payload'].get('action')=='REJECT')
    revoked=ws.delete_manual_sources('lot',REF,reject_source['id'],expected=rejected['revision'])
    assert revoked['coverage']['not_recovered']==1 and revoked['ready']==1
    with pytest.raises(ValueError,match='Workspace changed'):
        ws.edit_observation('lot',REF,second,'REJECT',{},'Stale',expected=edited['revision'])


def test_confirmation_is_exact_only_and_preserved_by_page_review():
    page={'page_ref':'p','page_record':{'source_digest':'abc'},'quality':{'parser':'PARTIAL'},'entities':[],
        'integration_context':{'revision':'r','page':{'source_digest':'abc'}},'gaps':[
        {'gap_id':'g','type':'ocr_quality','reason':'low_confidence_date_or_clock','status':'OPEN','reviewable':True,'anchor':{'word_indices':[1]},'ocr_evidence':{'text':'08:00'}},
        {'gap_id':'other','type':'ocr_quality','reason':'malformed_clock','status':'OPEN','reviewable':True,'anchor':{'word_indices':[2]}}]}
    original=deepcopy(page);item={**gap_payload(page,'g','Verified visible text'),'revision_id':'x','source_digest':'abc'}
    status=apply_confirmations(page,[item]);assert status[0]['status']=='active'
    assert [g['status'] for g in page['gaps']]==['MANUAL_CLOSED','OPEN']
    assert apply_page(page,None)['gaps'][0]['status']=='MANUAL_CLOSED'
    changed=deepcopy(original);changed['gaps'][0]['ocr_evidence']['text']='09:00'
    assert apply_confirmations(changed,[item])[0]['status']=='conflicting'
    with pytest.raises(ValueError,match='visible low-confidence'):
        gap_payload(original,'other','Verified')


def test_manual_row_date_cascades_bound_events_and_projections(tmp_path):
    root=tmp_path/'lot';setup(root,has_period=True,observations=[dict(type='event',day=12,time='18:00',direction='U')])
    ws=workspace(tmp_path);ws.import_lot('lot',root);before=ws.page('lot',REF)
    date_node=next(e for e in before['page']['entities'] if e['type']=='date' and e['value'].get('date'))
    original_id=date_node['id']; row=date_node['parent_id']
    bound={e['id'] for e in before['page']['entities'] if e['type']=='event' and e['parent_id']==row}
    assert bound
    after=ws.correct_row_date('lot',REF,original_id,'2020-11-13','Verified original date',expected=before['revision'])
    assert next(e for e in after['page']['entities'] if e['id']==original_id)['value']['date']=='2020-11-13'
    assert all(e['value']['date']=='2020-11-13' and e['parent_id']==row for e in after['page']['entities'] if e['id'] in bound)
    assert all(e['value']['date']==next(o['value']['date'] for o in before['page']['entities'] if o['id']==e['id']) for e in after['page']['entities'] if e['type']=='event' and e['id'] not in bound)
    assert after['parsed']==before['parsed']; assert ws.pages('lot')['summary']['ready_events']==after['ready']
    assert ws.page('lot',REF,Profile(manual=False))['page']['entities']==before['page']['entities']
    # Delivery reads current READY projection; row override does not generate files.
    import sqlite3,json
    with sqlite3.connect(ws.path) as db:
        ready={i:json.loads(v) for i,v in db.execute('select entity_id,payload from ready_projection where lot=?',('lot',))}
    assert all(ready[i]['date']=='2020-11-13' for i in bound if i in ready)


def test_linked_ocr_date_correction_cascades_two_punches_and_preserves_residual_gap(tmp_path,monkeypatch):
    from core.semantic import convert
    from test_semantic_pipeline import publish,publish_parsed
    monkeypatch.setattr(convert,'ocr_issues',lambda *_:[
        {'reason':'low_confidence_date_or_clock','word_indices':[10],'line_id':'l1','text':'12','confidence':35},
        {'reason':'low_confidence_date_or_clock','word_indices':[30],'line_id':'l1','text':'U14:00','confidence':40}])
    root=tmp_path/'lot';publish(root,resolved=True);publish_parsed(root)
    ws=workspace(tmp_path);ws.import_lot('lot',root);before=ws.page('lot',REF)
    date_entity=next(e for e in before['page']['entities'] if e['type']=='date'); events=[e for e in before['page']['entities'] if e['type']=='event']
    assert len(events)==2
    gap=next(g for g in before['page']['gaps'] if g.get('ocr_evidence',{}).get('text')=='12')
    residual=next(g['gap_id'] for g in before['page']['gaps'] if g.get('ocr_evidence',{}).get('text')=='U14:00')
    confirmed=ws.confirm_gap('lot',REF,gap['gap_id'],'Text verified',expected=before['revision'])
    assert confirmed['ready']==2 and confirmed['page']['entities']==before['page']['entities']
    assert next(g['status'] for g in confirmed['page']['gaps'] if g['gap_id']==residual)=='OPEN'
    source=next(s for s in confirmed['sources'] if s['payload'].get('operation')=='GAP_CONFIRMATION')
    reset=ws.delete_manual_sources('lot',REF,source['id'],expected=confirmed['revision'])
    changed=ws.correct_row_date('lot',REF,date_entity['id'],'2020-11-13','Corrected day visually',expected=reset['revision'],gap_id=gap['gap_id'])
    new=[e for e in changed['page']['entities'] if e['type']=='event']
    assert {e['id'] for e in new}=={e['id'] for e in events} and all(e['value']['date']=='2020-11-13' for e in new)
    assert next(g['status'] for g in changed['page']['gaps'] if g['gap_id']==gap['gap_id'])=='MANUAL_CLOSED'
    assert next(g['status'] for g in changed['page']['gaps'] if g['gap_id']==residual)=='OPEN'
    assert changed['page']['quality']['functional_state']=='REVIEW_REQUIRED'
    # Revocation restores exact source evidence and original dates.
    source=next(s for s in changed['sources'] if s['payload'].get('operation')=='ROW_DATE_OVERRIDE')
    reverted=ws.delete_manual_sources('lot',REF,source['id'],expected=changed['revision'])
    assert reverted['page']['entities']==before['page']['entities']
    manual=ws.edit_event('lot',REF,'UPDATE',{'date':'2020-11-14'},events[0]['id'],'Earlier explicit event correction',expected=reverted['revision'])
    with pytest.raises(ValueError):
        ws.correct_row_date('lot',REF,date_entity['id'],'2020-11-15','Conflicts with earlier correction',expected=manual['revision'],gap_id=gap['gap_id'])
    assert ws.page('lot',REF)['page']['entities']==manual['page']['entities']


def test_ocr_confirmation_does_not_make_unresolved_event_ready(tmp_path,monkeypatch):
    from core.semantic import convert
    from test_semantic_pipeline import publish,publish_parsed
    monkeypatch.setattr(convert,'ocr_issues',lambda *_:[{'reason':'low_confidence_date_or_clock','word_indices':[30],
        'line_id':'l1','text':'U14:00','confidence':40}])
    root=tmp_path/'lot';publish(root,has_period=False);publish_parsed(root)
    ws=workspace(tmp_path);ws.import_lot('lot',root);before=ws.page('lot',REF)
    gap=next(g for g in before['page']['gaps'] if g.get('ocr_evidence'))
    after=ws.confirm_gap('lot',REF,gap['gap_id'],'Only the ink reading is verified',expected=before['revision'])
    assert before['ready']==after['ready']==0 and after['page']['entities']==before['page']['entities']
    assert after['page']['quality']['functional_state']=='REVIEW_REQUIRED'


def test_observation_source_and_human_revision_survive_parser_sync(tmp_path):
    from test_semantic_pipeline import publish,publish_parsed
    root=tmp_path/'lot';setup(root,observations=[dict(type='event',day=None,time='18:00',direction='U')])
    ws=workspace(tmp_path);ws.import_lot('lot',root);before=ws.page('lot',REF)
    observation=next(d['observation_id'] for d in before['decisions'] if d.get('observation_id'))
    changed=ws.edit_observation('lot',REF,observation,'CORRECT',{'date':'2020-11-12','time':'18:00','direction':'U'},'Verified',expected=before['revision'])
    sources={s['id'] for s in changed['sources']};entity=next(e['id'] for e in changed['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='18:00')
    publish(root,resolved=True);publish_parsed(root)
    sync=ws.sync_lot('lot');assert sync['detached']==0
    after=ws.page('lot',REF);assert {s['id'] for s in after['sources']}==sources
    assert any(e['id']==entity and e['value']['event_time_hhmm']=='18:00' for e in after['page']['entities'])
    assert after['coverage']['represented_manual_override']==1
