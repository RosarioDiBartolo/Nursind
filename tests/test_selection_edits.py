import pytest
from core.workspace.selection_edits import edit_selection
from core.workspace.store import Workspace
from test_manual_period import setup


def test_atomic_period_and_classification_preview_cas_and_rollback(tmp_path):
    root=tmp_path/'lot';original,_=setup(root,pages=2)
    refs=[p['page_ref'] for p in original['pages']]
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    rev=ws.status('lot')['revision'];before=ws.sources('lot')
    actions=[{'kind':'period','period':'2020-12'},{'kind':'classification','state':'PARTIAL'}]
    preview=edit_selection(ws,'lot',refs,actions,expected=rev)
    assert preview['revision']==rev and preview['pages']==2 and len(preview['changes'])==4 and not preview['applied']
    assert ws.sources('lot')==before
    with pytest.raises(ValueError,match='Preview identity mismatch'):
        edit_selection(ws,'lot',refs,actions,expected=rev,preview_id='wrong',apply=True)
    result=edit_selection(ws,'lot',refs,actions,expected=rev,preview_id=preview['preview_id'],apply=True)
    assert result['applied'] and result['revision']==rev+4
    assert len(ws.sources('lot'))==len(before)+4
    with pytest.raises(ValueError,match='Workspace changed'):
        edit_selection(ws,'lot',refs,actions,expected=rev,preview_id=preview['preview_id'],apply=True)


def test_atomic_rejects_conflict_and_existing_approval(tmp_path):
    root=tmp_path/'lot';original,_=setup(root,pages=2);refs=[p['page_ref'] for p in original['pages']]
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    rev=ws.status('lot')['revision'];before=ws.sources('lot')
    with pytest.raises(ValueError,match='incompatible'):
        edit_selection(ws,'lot',refs,[{'kind':'period','period':'2020-12'},{'kind':'classification','state':'NON_ATTENDANCE'}],expected=rev)
    ws.set_page_state('lot',refs[1],'PARTIAL',expected=rev);rev=ws.status('lot')['revision'];before=ws.sources('lot')
    with pytest.raises(ValueError,match='Active review source'):
        edit_selection(ws,'lot',refs,[{'kind':'period','period':'2020-12'},{'kind':'classification','state':'PARTIAL'}],expected=rev)
    assert ws.sources('lot')==before and ws.status('lot')['revision']==rev


def test_atomic_apply_projection_failure_rolls_back(tmp_path,monkeypatch):
    root=tmp_path/'lot';original,_=setup(root,pages=2);refs=[p['page_ref'] for p in original['pages']]
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    rev=ws.status('lot')['revision'];before=ws.sources('lot');pages=ws.pages('lot')
    actions=[{'kind':'period','period':'2020-12'},{'kind':'classification','state':'PARTIAL'}]
    preview=edit_selection(ws,'lot',refs,actions,expected=rev)
    project=ws._project
    def fail_after_projection(db,lot,result):
        project(db,lot,result)
        raise RuntimeError('injected projection failure')
    monkeypatch.setattr(ws,'_project',fail_after_projection)
    with pytest.raises(RuntimeError,match='injected'):
        edit_selection(ws,'lot',refs,actions,expected=rev,preview_id=preview['preview_id'],apply=True)
    assert ws.sources('lot')==before and ws.status('lot')['revision']==rev and ws.pages('lot')==pages


def test_atomic_inspector_routes(tmp_path):
    from types import SimpleNamespace
    from api.inspector import InspectorService
    root=tmp_path/'lot';original,_=setup(root);ref=original['pages'][0]['page_ref']
    service=InspectorService(SimpleNamespace(root=tmp_path,lots={'lot':root}),tmp_path/'state')
    service.workspace.import_lot('lot',root);rev=service.workspace.status('lot')['revision'];before=service.workspace.sources('lot')
    payload={'lot':'lot','refs':[ref],'revision':rev,'actions':[{'kind':'period','period':'2020-12'},{'kind':'classification','state':'PARTIAL'}]}
    preview=service.post('/api/workspace/selection-edit/preview',payload)
    assert preview.status==200 and preview.body['revision']==rev and service.workspace.sources('lot')==before
    payload['preview_id']=preview.body['preview_id'];applied=service.post('/api/workspace/selection-edit/apply',payload)
    assert applied.status==201 and applied.body['applied'] and applied.body['revision']==rev+2
    assert service.post('/api/workspace/selection-edit/apply',payload).status==409


def test_duplicate_refs_across_lots_only_selected_lot_mutated(tmp_path):
    ws=Workspace(tmp_path/'ws.sqlite');refs=[]
    for key in ('A','B'):
        root=tmp_path/key;doc,_=setup(root);ws.import_lot(key,root);refs.append(doc['pages'][0]['page_ref'])
    assert refs[0]==refs[1]
    rev=ws.status('A')['revision'];before=ws.sources('A');actions=[{'kind':'classification','state':'PARTIAL'}]
    preview=edit_selection(ws,'B',[refs[1]],actions,expected=rev)
    assert ws.sources('A')==before and ws.status('A')['revision']==rev
    with pytest.raises(ValueError):edit_selection(ws,'A',[refs[0]],actions,expected=rev,preview_id=preview['preview_id'],apply=True)
    applied=edit_selection(ws,'B',[refs[1]],actions,expected=rev,preview_id=preview['preview_id'],apply=True)
    assert applied['applied'] and ws.sources('A')==before
    with pytest.raises(ValueError,match='Workspace changed'):edit_selection(ws,'B',[refs[1]],actions,expected=rev,preview_id=preview['preview_id'],apply=True)
