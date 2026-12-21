"""Incremental bulk updates use the same semantic engine as interactive edits."""
import json
from copy import deepcopy

import pytest

from core.integration.ai_review_state import INPUT
from core.semantic.publication import publish as publish_canonical, read_documents
from core.semantic.source import current_parsed
from core.workspace.store import Workspace
from core.workspace.migrate import plan_lots
from test_manual_period import setup
from test_semantic_pipeline import publish, publish_parsed


def two_documents(tmp_path):
    root=tmp_path/'Block'/'lot'
    first,_=setup(root,pages=2)
    second_root=tmp_path/'fixture'
    publish(second_root,card='other',has_period=True,page_count=2)
    publish_parsed(second_root)
    second,=read_documents(second_root,'parsed')
    # Two independent canonical documents with AI readings from the same
    # run; include the entire document to exercise adjacent recovery.
    info=current_parsed(root)
    publish_canonical(root,'parsed',[first,second],{'parser_revision':info['parser_revision']})
    raw=json.loads((root/INPUT).read_text())
    for page in second['pages']:
        view=page['integration_context']
        raw['pages'].append(dict(page_ref=page['page_ref'],revision=view['revision'],
            source_digest=view['page']['source_digest'],status='ok',
            observations=[dict(type='event',day=12,time='18:00',direction='U')]))
    (root/INPUT).write_text(json.dumps(raw))
    return root,first,second


def snapshot(ws,lot):
    with ws.transaction() as db:
        return {
            'pages': [tuple(r) for r in db.execute(
                "SELECT ref,ready,open_gaps,ai_missing,period_eligible FROM explorer_projection "
                "WHERE lot=? AND stage='effective' ORDER BY ref",(lot,))],
            'list': [(r['ref'],r['stage'],json.loads(r['payload'])) for r in db.execute(
                'SELECT * FROM explorer_projection WHERE lot=? ORDER BY ref,stage',(lot,))],
            'ready': [(r['entity_id'],json.loads(r['payload'])) for r in db.execute(
                'SELECT * FROM ready_projection WHERE lot=? ORDER BY entity_id',(lot,))],
        }


def test_parallel_and_sequential_projections_match_full_composition(tmp_path):
    root,first,second=two_documents(tmp_path)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    lot='Block/lot'
    imported=ws.import_lot(lot,root,workers=2)
    assert imported['documents']==imported['recomposed']==2
    ws.set_period(lot,first['pages'][0]['page_ref'],'2020-11')
    full=ws.compose(lot)
    for doc in full['documents']:
        for page in doc['pages']:
            assert ws.page(lot,page['page_ref'])['page']==json.loads(json.dumps(page))
    assert ws.pages(lot)['summary']['ready_events']==full['report']['ready_events']
    before=snapshot(ws,lot)
    sources=ws.sources(lot)
    unchanged=ws.refresh(lot,workers=2)
    assert unchanged['reused']==2 and unchanged['recomposed']==0
    sequential=ws.refresh(lot,workers=1,force=True)
    assert sequential['recomposed']==2
    assert snapshot(ws,lot)==before
    parallel=ws.refresh(lot,workers=2,force=True)
    assert parallel['recomposed']==2
    assert snapshot(ws,lot)==before
    assert ws.sources(lot)==sources
    # Projection-only staleness reuses the compressed composed document,
    # even when the lot-level policy has not changed.
    with ws.transaction(write=True) as db:
        db.execute("UPDATE document_projection SET projection_key='old' WHERE lot=? AND doc=?",
                   (lot,second['document_id']))
    row,=plan_lots(ws,tmp_path,'Block')
    assert row['operation']=='refresh'
    assert row['composition_pending']==0 and row['projection_pending']==1
    refreshed=ws.refresh(lot)
    assert refreshed['reprojected']==1 and refreshed['recomposed']==0 and refreshed['reused']==1
    assert snapshot(ws,lot)==before


def test_sync_reads_only_changed_documents_and_keeps_sources(tmp_path):
    root,first,second=two_documents(tmp_path)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    lot='Block/lot'
    ws.import_lot(lot,root)
    ref=first['pages'][0]['page_ref']
    ws.set_period(lot,ref,'2020-11')
    before=ws.page(lot,ref)
    source_ids={s['id'] for s in ws.sources(lot)}
    changed=deepcopy(second)
    changed['pages'][0]['page_record']['source_file_name']='renamed.pdf'
    info=current_parsed(root)
    publish_canonical(root,'parsed',[first,changed],{'parser_revision':info['parser_revision']})
    row,=plan_lots(ws,tmp_path,'Block')
    assert row['operation']=='sync'
    result=ws.sync_lot(lot)
    assert result['parsed_changed']==1 and result['reused']==1
    assert result['recomposed']==1 and result['detached']==0
    assert ws.page(lot,ref)['page']==before['page']
    assert {s['id'] for s in ws.sources(lot)}==source_ids
    assert ws.page(lot,changed['pages'][0]['page_ref'])['page']['page_record']['source_file_name']=='renamed.pdf'


def test_failed_rebuild_rolls_back_whole_lot(tmp_path,monkeypatch):
    from core.workspace import store
    root,_,_=two_documents(tmp_path)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    lot='Block/lot'
    ws.import_lot(lot,root)
    before=snapshot(ws,lot)
    revision=ws.status(lot)['revision']
    original=store.build_document
    calls=[]
    def failing(*args):
        calls.append(1)
        if len(calls)==2:
            raise RuntimeError('synthetic failure')
        return original(*args)
    monkeypatch.setattr(store,'build_document',failing)
    with pytest.raises(RuntimeError,match='synthetic failure'):
        ws.refresh(lot,force=True,workers=1)
    assert len(calls)==2
    assert snapshot(ws,lot)==before
    assert ws.status(lot)['revision']==revision


def test_workspace_cli_plans_without_writes_and_reports_updates(tmp_path,capsys):
    from api.cli import main
    setup(tmp_path/'Block'/'lot')
    scope=['--runs',str(tmp_path),'--block','Block']
    assert main(['workspace','update',*scope,'--dry-run','--json'])==0
    output=json.loads(capsys.readouterr().out)
    assert output['plan'][0]['operation']=='import'
    assert not (tmp_path/'.workspace.sqlite').exists()
    assert not (tmp_path/'.workspace-reports').exists()
    assert main(['workspace','update',*scope,'--workers','1','--json'])==0
    output=json.loads(capsys.readouterr().out)
    assert output['counts']['imported']==1
    assert output['lots'][0]['timings']['composition']>=0
    assert output['report']
    assert main(['workspace','status',*scope,'--json'])==0
    output=json.loads(capsys.readouterr().out)
    assert output['plan'][0]['operation']=='skip'
    assert output['plan'][0]['reusable_documents']==1
    assert main(['workspace','refresh',*scope,'--workers','1','--json'])==0
    output=json.loads(capsys.readouterr().out)
    assert output['lots'][0]['reused']==1
