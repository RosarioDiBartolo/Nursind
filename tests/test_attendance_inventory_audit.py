import csv
import json
import subprocess
import sys

import pytest

from core.workspace.attendance_discovery import discover
from core.workspace.attendance_inventory_audit import audit_scope
from test_attendance_preview import workspace_fixture


@pytest.mark.parametrize('kind,status',[('scan','COMPLETE'),('no_text_no_image','PARTIAL'),('unknown','PARTIAL')])
def test_scope_distinguishes_scan_blank_and_unknown_without_ocr(tmp_path,kind,status):
    ws,doc,ref,source=workspace_fixture(tmp_path)
    lot='Blocco 1/test/artifacts'
    ws.import_lot(lot,source.parents[2])
    digest=json.loads(source.read_bytes())['extraction']['source_sha256']
    census=tmp_path/'census.csv'
    with census.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,['lot','sha256','page','native_chars','status'])
        writer.writeheader()
        writer.writerow(dict(lot=lot,sha256=digest,page=1,native_chars=0,status=kind))
        writer.writerow(dict(lot=lot,sha256='b'*64,page=2,native_chars=100,status='native'))
    original=ws.page(lot,ref)
    discover(ws.path,census,limit=1)
    result,_=audit_scope(ws.path,census)
    assert result['status']==status and result['counts'][kind]==1
    assert result['counts']['native_out_of_scope']==1 and result['counts']['unmapped']==0
    assert result['counts']['held']==int(kind!='scan')
    assert ws.page(lot,ref)==original and not result['coverage_complete_claimed']
    from api.attendance_discovery import summary
    from core.workspace.global_parser_replay import ro,revision
    from contextlib import closing
    with closing(ro(ws.path)) as db:
        shown=summary(ws.path,db,revision(db),lot,ref)
    assert shown['source_scope']['kind']==kind
    assert shown['status']==status
    assert 'period_evidence' in shown
    if kind!='scan':
        assert shown['period_evidence']['reason']=='source_scope_hold'
    if kind=='no_text_no_image':
        assert shown['source_scope']['reason']=='no_text_no_image_requires_blank_proof'
        command=[sys.executable,'src/scripts/preview_attendance.py','--workspace',str(ws.path),'--census',str(census),'--audit-scope']
        for mode in ([],['--verbose'],['--json']):
            run=subprocess.run(command+mode,capture_output=True,text=True,timeout=60)
            assert run.returncode==2 and 'Attendance source scope' in run.stderr
            if mode==['--json']:
                assert json.loads(run.stdout)['counts']['held']==1
            else:
                assert len(run.stdout.splitlines())==1 and 'HOLD' in run.stdout
