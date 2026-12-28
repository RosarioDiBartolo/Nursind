import csv
import json
import sqlite3
import time

from core.workspace.attendance_discovery import discover
from core.workspace.attendance_inventory_audit import audit_scope
from core.workspace.attendance_period_preview import summary
from core.workspace.global_parser_replay import ro, revision
from test_attendance_preview import workspace_fixture


def test_real_cli_holds_without_period_evidence_and_never_mutates_workspace(tmp_path,monkeypatch,capsys,caplog):
    ws,doc,ref,source=workspace_fixture(tmp_path)
    lot='Blocco 1/test/artifacts'
    ws.import_lot(lot,source.parents[2])
    digest=json.loads(source.read_bytes())['extraction']['source_sha256']
    census=tmp_path/'census.csv'
    with census.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,['lot','sha256','page','native_chars','status'])
        writer.writeheader()
        writer.writerow(dict(lot=lot,sha256=digest,page=1,native_chars=0,status='scan'))
    discover(ws.path,census,limit=1)
    audit_scope(ws.path,census)
    with sqlite3.connect(ws.path) as db:
        from core.workspace.canonical_page_state import materialize_page_state
        row=json.loads(db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(lot,ref)).fetchone()[0])
        row.update(materialize_page_state(row,'effective',history_scope='unknown'))
        db.execute("update explorer_projection set payload=? where lot=? and ref=? and stage='effective'",(json.dumps(row),lot,ref))
    original=ws.page(lot,ref)
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance_period as cli
    from core.workspace import attendance_period_preview as workflow
    progress=workflow.progress_operation
    recovery=workflow.materialize_period
    monkeypatch.setattr(workflow,'progress_operation',lambda *a,**k:progress(*a,**k,interval=.01))
    def slow(page):
        time.sleep(.04)
        return recovery(page)
    monkeypatch.setattr(workflow,'materialize_period',slow)
    caplog.set_level('INFO')
    for mode in ([],['--verbose'],['--json']):
        assert cli.main(['--workspace',str(ws.path),'--lot',lot,'--ref',ref]+mode)==2
        output=capsys.readouterr().out
        if mode==['--json']:
            result=json.loads(output)
            assert result['status']=='HOLD' and result['admission']=='HOLD_CANONICAL_ELIGIBILITY'
        else:
            assert len(output.splitlines())==1 and 'Report:' in output
    assert ws.page(lot,ref)==original
    assert 'heartbeat' in caplog.text and 'stato=partial' in caplog.text
    db=ro(ws.path)
    try:
        shown=summary(ws.path,revision(db),lot,ref,original['page'])
        assert shown['status']=='HOLD' and shown['proposed_canonical_state'] is None
    finally:
        db.close()
    def unsupported(*a,**k):
        raise ValueError('unsupported_deskew')
    monkeypatch.setattr(workflow,'raster',unsupported)
    held,_=workflow.build(ws.path,lot,ref)
    assert held['status']=='HOLD' and held['reason']=='unsupported_deskew'
    assert held['candidate']==original['page']
    output=workflow.report_path(ws.path,held['identity']['revision'],lot,ref)
    tampered=json.loads(output.read_bytes())
    tampered['added']=99
    output.write_text(json.dumps(tampered),encoding='utf-8')
    assert summary(ws.path,held['identity']['revision'],lot,ref,original['page'])['status']=='UNAVAILABLE'
