"""The known evidence-editor upgrade reuses only sealed unaffected documents."""
import json
import pytest
from core.workspace import projection_compatibility as compatibility
from core.workspace.store import Workspace
from test_manual_period import setup
from test_workspace_projection_delta import projection_snapshot


def test_exact_predecessor_policy_identity():
    assert compatibility.PREVIOUS=='646c840221e3c615acafc258b6175f7a2a84793086ddcbfebe010214d1d8f427'


def downgrade_checkpoint(ws, doc, *, source_ids=(), wrong=False):
    with ws.transaction(write=True) as db:
        manifest=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',('lot',)).fetchone()[0])
        keys=compatibility.previous_identities(manifest['document_hashes'][doc],list(source_ids))
        if wrong:keys=('invalid',keys[1])
        db.execute('UPDATE lots SET projection_policy=? WHERE id=?',(compatibility.PREVIOUS,'lot'))
        db.execute('UPDATE document_projection SET composition_key=?,projection_key=? WHERE lot=? AND doc=?',(*keys,'lot',doc))


def test_exact_old_checkpoint_reused(tmp_path,monkeypatch):
    monkeypatch.setattr(compatibility,'TARGET',compatibility.POLICY)
    root=tmp_path/'lot'; doc,_=setup(root,has_period=True,pages=2)
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    source_ids=[s['id'] for s in ws.sources('lot') if s['active']]
    before=projection_snapshot(ws);downgrade_checkpoint(ws,doc['document_id'],source_ids=source_ids)
    out=ws.refresh('lot',workers=1)
    assert out['reused_compatible']==1 and out['recomposed']==0
    assert ws.status('lot')['projection_current'] and projection_snapshot(ws)==before
    downgrade_checkpoint(ws,doc['document_id'],wrong=True)
    out=ws.refresh('lot',workers=1)
    assert out['reused_compatible']==0 and out['recomposed']==1


def test_manual_document_recomposed_even_with_exact_old_checkpoint(tmp_path,monkeypatch):
    monkeypatch.setattr(compatibility,'TARGET',compatibility.POLICY)
    root=tmp_path/'lot'; doc,_=setup(root,has_period=True,pages=2)
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    ref=doc['pages'][0]['page_ref'];ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    source_ids=[s['id'] for s in ws.sources('lot') if s['active']]
    before=projection_snapshot(ws);downgrade_checkpoint(ws,doc['document_id'],source_ids=source_ids)
    out=ws.refresh('lot',workers=1)
    assert out['reused_compatible']==0 and out['recomposed']==1
    assert projection_snapshot(ws)==before


@pytest.mark.parametrize('target', ['ROW_TARGET','TOKEN_TARGET'])
def test_missing_row_release_reuses_unchanged_manual_document(tmp_path,monkeypatch,target):
    monkeypatch.setattr(compatibility,target,compatibility.POLICY)
    assert compatibility.ROW_PREVIOUS==compatibility.TARGET
    root=tmp_path/'lot'; doc,_=setup(root,has_period=True,pages=2)
    ws=Workspace(tmp_path/'ws.sqlite');ws.import_lot('lot',root)
    ref=doc['pages'][0]['page_ref'];ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    before=projection_snapshot(ws); source_ids=[s['id'] for s in ws.sources('lot') if s['active']]
    with ws.transaction(write=True) as db:
        manifest=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',('lot',)).fetchone()[0])
        keys=compatibility.previous_identities(manifest['document_hashes'][doc['document_id']],source_ids,compatibility.ROW_PREVIOUS_COMPOSITION,compatibility.ROW_PREVIOUS_PROJECTION)
        db.execute('UPDATE lots SET projection_policy=? WHERE id=?',(compatibility.ROW_PREVIOUS,'lot'))
        db.execute('UPDATE document_projection SET composition_key=?,projection_key=? WHERE lot=? AND doc=?',(*keys,'lot',doc['document_id']))
    out=ws.refresh('lot',workers=1)
    assert out['reused_compatible']==1 and out['recomposed']==0
    assert projection_snapshot(ws)==before
