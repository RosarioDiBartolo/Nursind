import csv
import json
import sqlite3

import pytest

from core.workspace.attendance_discovery import discover, non_native_inventory
from test_attendance_preview import workspace_fixture


@pytest.mark.parametrize('native_flag,missing_pdf',[(False,False),(True,False),(True,True)])
def test_scan_discovery_includes_unreviewed_without_new_ocr_and_is_resumable(tmp_path,monkeypatch,native_flag,missing_pdf):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    lot = 'Blocco 1/test/artifacts'
    ws.import_lot(lot,source.parents[2])
    if native_flag:
        from core.workspace.global_parser_replay import packed,unpack
        with sqlite3.connect(ws.path) as db:
            detail=unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()[0])
            detail['page']['diagnostics']['signals']['native_text']=True
            db.execute('update detail_projection set payload=? where lot=? and ref=?',(packed(detail),lot,ref))
    if missing_pdf:
        monkeypatch.setattr('core.workspace.attendance_discovery.PDFSources.resolve',lambda *a:None)
    original = ws.page(lot,ref)
    digest = json.loads(source.read_bytes())['extraction']['source_sha256']
    census = tmp_path/'census.csv'
    with census.open('w',newline='') as stream:
        writer = csv.DictWriter(stream,['lot','sha256','page','native_chars','status'])
        writer.writeheader()
        writer.writerow(dict(lot=lot,sha256=digest,page=1,native_chars=0,status='scan'))
        writer.writerow(dict(lot='Blocco 2-input/native/artifacts',sha256='b'*64,page=1,native_chars=80,status='native'))
    assert non_native_inventory(census)=={(lot,digest,1)}
    report,path = discover(ws.path,census,limit=1)
    assert report['counts']['pages']==1 and report['counts']['processed']==1
    assert report['counts']['status']==('PARTIAL' if missing_pdf else 'COMPLETE')
    again,_ = discover(ws.path,census,limit=1)
    assert again['counts']['processed']==0 and again['counts']['reused']==1
    assert again['counts']['held_pages']==int(missing_pdf)
    assert again['counts']['status']==report['counts']['status']
    assert ws.page(lot,ref)==original and path.is_file()
    from core.workspace.global_parser_replay import ro, revision
    from api.attendance_discovery import summary
    from core.workspace.attendance_inventory_audit import audit_scope
    from contextlib import closing
    with closing(ro(ws.path)) as db:
        unaudited=summary(ws.path,db,revision(db),lot,ref)
    assert unaudited['status']=='PARTIAL'
    assert unaudited['source_scope']['reason']=='source_scope_not_audited'
    audit_scope(ws.path,census)
    with closing(ro(ws.path)) as db:
        exposed = summary(ws.path,db,revision(db),lot,ref)
    assert exposed['status']==('PARTIAL' if missing_pdf else 'COMPLETE')
    if not missing_pdf:
        assert exposed['canonical_state']['proposed_state'] is None
    assert exposed['expectations']['scope']=='non_native_person_within_lot'
