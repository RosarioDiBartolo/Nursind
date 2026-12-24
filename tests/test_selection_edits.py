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


def test_large_four_lot_atomic_preview_apply_and_last_lot_rollback(tmp_path,monkeypatch):
    from core.workspace import selection_edits as edits
    ws=Workspace(tmp_path/'ws.sqlite');pairs=[];lots=['A','B','C','D']
    for key in lots:
        root=tmp_path/key;doc,_=setup(root,pages=30,has_period=True)
        ws.import_lot(key,root);pairs.extend(dict(lot=key,ref=p['page_ref']) for p in doc['pages'])
    assert len(pairs)==120 and len({p['ref'] for p in pairs})==30
    revision=ws.status('A')['revision'];actions=[{'kind':'classification','state':'PARTIAL'}]
    def snapshot():
        with ws.transaction() as db:
            return {table:[tuple(row) for row in db.execute(f'SELECT * FROM {table} ORDER BY rowid')] for table in ('sources','changes','explorer_projection','detail_projection','document_projection','metadata')}
    before=snapshot();calls=[];compose=edits.compose
    def counted(*args,**kwargs):
        calls.append(1);return compose(*args,**kwargs)
    monkeypatch.setattr(edits,'compose',counted)
    preview=edits.edit_selection_pages(ws,pairs,actions,expected=revision)
    assert preview['schema']==edits.MULTI_SCHEMA and preview['pages']==120 and preview['operations']==120
    assert {v['lot']:v['pages'] for v in preview['lots']}=={k:30 for k in lots}
    assert preview['revision']==revision and snapshot()==before and len(calls)==8
    with pytest.raises(ValueError,match='Duplicate page identity'):edits.edit_selection_pages(ws,pairs+[pairs[0]],actions,expected=revision)
    with pytest.raises(ValueError,match='Unknown page'):edits.edit_selection_pages(ws,pairs+[dict(lot='D',ref='missing')],actions,expected=revision)
    with pytest.raises(ValueError,match='Preview identity mismatch'):edits.edit_selection_pages(ws,pairs[:-1],actions,expected=revision,preview_id=preview['preview_id'],apply=True)
    project=ws._project;seen=[]
    def fail_last(db,lot,result):
        project(db,lot,result);seen.append(lot)
        if lot=='D':raise RuntimeError('injected final-lot projection failure')
    monkeypatch.setattr(ws,'_project',fail_last)
    with pytest.raises(RuntimeError,match='final-lot'):edits.edit_selection_pages(ws,pairs,actions,expected=revision,preview_id=preview['preview_id'],apply=True)
    assert seen==lots and snapshot()==before
    monkeypatch.setattr(ws,'_project',project);calls.clear()
    applied=edits.edit_selection_pages(ws,list(reversed(pairs)),actions,expected=revision,preview_id=preview['preview_id'],apply=True)
    assert applied['applied'] and applied['revision']==revision+120 and len(calls)==8
    assert applied['lots']==preview['lots'] and applied['ready_delta']==preview['ready_delta']
    with ws.transaction() as db:
        active=db.execute("SELECT lot,count(*) FROM sources WHERE kind='review' AND origin='manual' AND active=1 GROUP BY lot").fetchall()
        assert dict(active)=={k:30 for k in lots}
        projected=db.execute("SELECT lot,count(*) FROM explorer_projection WHERE stage='effective' AND json_extract(payload,'$.manual_classification.state')='PARTIAL' AND json_extract(payload,'$.manual_classification.status')='active' GROUP BY lot").fetchall()
        assert dict(projected)=={k:30 for k in lots}
    with pytest.raises(ValueError,match='Workspace changed'):edits.edit_selection_pages(ws,pairs,actions,expected=revision,preview_id=preview['preview_id'],apply=True)


def test_existing_inactive_identical_source_rejected_without_projection_change(tmp_path):
    from core.workspace.selection_edits import edit_selection_pages
    root=tmp_path/'lot';doc,_=setup(root);ref=doc['pages'][0]['page_ref'];ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('A',root)
    from core.semantic.page_classification import prepare_classification
    with ws.transaction(write=True) as db:
        doc_id=ws._doc(db,'A',ref);before=ws._compose(db,'A',doc=doc_id)
        payload=prepare_classification(ws._page(before,ref),'PARTIAL')
        identity=ws._add_source(db,'A',ref,'review','manual',payload,active=False)
        ws._record(db,'test_fixture','A',identity)
    rev=ws.status('A')['revision'];before=ws.sources('A')
    with pytest.raises(ValueError,match='Identical source already exists'):edit_selection_pages(ws,[dict(lot='A',ref=ref)],[{'kind':'classification','state':'PARTIAL'}],expected=rev)
    assert ws.status('A')['revision']==rev and ws.sources('A')==before


def test_multi_lot_inspector_routes_and_v1_transport_guard(tmp_path):
    from types import SimpleNamespace
    from api.inspector import InspectorService
    roots={};pairs=[]
    for lot in ('A','B'):
        root=tmp_path/lot;roots[lot]=root;doc,_=setup(root);pairs.append(dict(lot=lot,ref=doc['pages'][0]['page_ref']))
    service=InspectorService(SimpleNamespace(root=tmp_path,lots=roots),tmp_path/'state')
    for lot,root in roots.items():service.workspace.import_lot(lot,root)
    rev=service.workspace.status('A')['revision'];payload=dict(pages=pairs,actions=[{'kind':'classification','state':'PARTIAL'}],revision=rev)
    preview=service.post('/api/workspace/selection-edit/preview',payload);assert preview.status==200 and preview.body['pages']==2
    assert service.post('/api/workspace/selection-edit/preview',{**payload,'lot':'A'}).status==409
    assert service.post('/api/workspace/selection-edit/preview',{**payload,'pages':pairs+[dict(lot='unknown',ref='x')]}).status==409
    applied=service.post('/api/workspace/selection-edit/apply',{**payload,'preview_id':preview.body['preview_id']});assert applied.status==201 and applied.body['revision']==rev+2
    from api.server import MAX_BODY,MAX_SELECTION_BODY
    assert MAX_BODY==1024*1024 and MAX_SELECTION_BODY>MAX_BODY
