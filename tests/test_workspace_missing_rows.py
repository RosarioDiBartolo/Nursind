"""Missing row decisions are atomic, evidence-bound and independent of page review."""
from copy import deepcopy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import Gap,SpatialAnchor,entity_id
from dataclasses import asdict
from core.workspace import missing_row_detection as detection,missing_row_store as store
from core.workspace.composition import Profile
from core.workspace.missing_row_evidence import RESOLUTION
from test_workspace import workspace
from test_manual_period import setup
from test_semantic_pipeline import REF


def candidate(page):
    g=page['geometry'];v=page['integration_context'];ref=page['page_ref'];bbox=[.1,.3,.9,.4]
    gap=asdict(Gap(entity_id(ref,'gap','missing-13'),ref,'missing_daily_row',None,ref,'suspected_missing_daily_row',
        SpatialAnchor(g['layout_revision'],boxes=[bbox],method='hypothesized_row_bbox'),v['revision'],True))
    gap['row_evidence']=dict(expected_date='2020-11-13',bbox=bbox,bbox_hypothesized=True,source_digest=v['page']['source_digest'],
        layout_revision=g['layout_revision'],witness_identity=fingerprint([g['layout_revision'],'sample-witness']))
    return [gap]


def fixture(tmp_path,monkeypatch,proof=None):
    root=tmp_path/'lot';setup(root,has_period=True,observations=[])
    ws=workspace(tmp_path);ws.import_lot('lot',root)
    for module in (detection,store):
        monkeypatch.setattr(module,'detect_missing_rows',candidate)
        monkeypatch.setattr(module,'recover_candidate',lambda *_:deepcopy(proof))
    return ws


def get_gap(ws):
    return next(g for g in ws.page('lot',REF)['page']['gaps'] if g['type']=='missing_daily_row')


def test_manual_row_and_revoke_and_page_review(tmp_path,monkeypatch):
    ws=fixture(tmp_path,monkeypatch);before=ws.page('lot',REF);ready=before['ready']
    dry=ws.scan_missing_rows('lot',REF,expected=before['revision'],dry_run=True)
    assert dry['detected']==1 and dry['added']==0 and ws.page('lot',REF)['revision']==before['revision']
    scanned=ws.scan_missing_rows('lot',REF,expected=before['revision']);gap=get_gap(ws)
    assert scanned['added']==1 and gap['status']=='OPEN'
    again=ws.scan_missing_rows('lot',REF,expected=scanned['revision'])
    assert again['added']==0 and again['revision']==scanned['revision']
    reviewed=ws.set_review('lot',REF,True,expected=again['revision']);assert get_gap(ws)['status']=='OPEN'
    after=ws.resolve_missing_row('lot',REF,gap['gap_id'],'RECONSTRUCT','2020-11-13',[
        {'time':'07:01','direction':'E'},{'time':'14:00','direction':'U'}],'Visual PDF verification',expected=reviewed['revision'])
    assert after['ready']==ready+2 and get_gap(ws)['status']=='RESOLVED'
    event_ids=[e['id'] for e in after['page']['entities'] if e['type']=='event' and e['value'].get('date')=='2020-11-13']
    assert len(event_ids)==2 and len({e['parent_id'] for e in after['page']['entities'] if e['id'] in event_ids})==1
    assert after['parsed']==before['parsed'];assert ws.pages('lot')['summary']['ready_events']==after['ready']
    manual_off=ws.page('lot',REF,Profile(manual=False));assert manual_off['ready']==ready
    assert next(g['status'] for g in manual_off['page']['gaps'] if g['gap_id']==gap['gap_id'])=='OPEN'
    source=next(s for s in after['sources'] if s['payload'].get('operation')==RESOLUTION)
    revoked=ws.delete_manual_sources('lot',REF,source['id'],expected=after['revision']);assert revoked['ready']==ready and get_gap(ws)['status']=='OPEN'
    with pytest.raises(ValueError):ws.resolve_missing_row('lot',REF,gap['gap_id'],'RECONSTRUCT','2020-11-13',[{'time':'08:00','direction':'E'}],'Stale',expected=after['revision'])


@pytest.mark.parametrize('action,expected_rows',[('ABSENT',0),('EMPTY',1)])
def test_distinguishes_absent_and_empty(tmp_path,monkeypatch,action,expected_rows):
    ws=fixture(tmp_path,monkeypatch);a=ws.scan_missing_rows('lot',REF);gap=get_gap(ws);before=ws.page('lot',REF)
    result=ws.resolve_missing_row('lot',REF,gap['gap_id'],action,'2020-11-13' if action=='EMPTY' else None,[],'Verified PDF',expected=a['revision'])
    assert result['ready']==before['ready'] and get_gap(ws)['status']=='RESOLVED'
    assert sum(e['type']=='date' and e['value'].get('date')=='2020-11-13' for e in result['page']['entities'])==expected_rows


def test_auto_recovery_uses_exact_ocr_proof_and_preserves_manual(tmp_path,monkeypatch):
    proof={'date':'2020-11-13','events':[{'time':'07:01','direction':'E','bbox':[.2,.31,.3,.33],'word_indices':[10]},
        {'time':'14:00','direction':'U','bbox':[.4,.31,.5,.33],'word_indices':[30]}],'reason':'Independent OCR evidence'}
    ws=fixture(tmp_path,monkeypatch,proof);before=ws.page('lot',REF)
    scanned=ws.scan_missing_rows('lot',REF,recover=True,expected=before['revision']);assert scanned['recovered']==1
    after=ws.page('lot',REF);assert after['ready']==before['ready']+2 and get_gap(ws)['status']=='RESOLVED'
    normalized=[e for e in after['page']['entities'] if e['type']=='event' and e['value'].get('date')=='2020-11-13']
    assert all(e['provenance']['origin']=='parser' and e['anchor']['word_indices'] for e in normalized)
    changed=ws.edit_event('lot',REF,'UPDATE',{'time':'07:03'},normalized[0]['id'],'Human correction',expected=after['revision'])
    again=ws.scan_missing_rows('lot',REF,recover=True,expected=changed['revision']);assert again['recovered']==0
    assert any(e['id']==normalized[0]['id'] and e['value']['event_time_hhmm']=='07:03' for e in ws.page('lot',REF)['page']['entities'])
