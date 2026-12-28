import json
import sqlite3

from core.workspace import attendance_blank_summary as module
from core.workspace.attendance_blank_audit import audit
from core.pipeline.fingerprints import fingerprint
from test_attendance_blank_audit import audit_fixture


def test_summary_bound_receipt_keeps_pdf_frame_distinct(tmp_path,monkeypatch):
    journal,sources,visual,_=audit_fixture(tmp_path)
    report,path=audit(journal,sources,visual,tmp_path/'blank-audit-v1',expected_revision=7,expected_policy='frozen')
    # Keep the fixture path while checking the exact policy directory identity.
    report['identity']['policy']=tmp_path.name
    with sqlite3.connect(journal) as db:
        db.execute("update meta set value=? where key='identity'",(json.dumps(report['identity']),))
    path.write_text(json.dumps(report))
    monkeypatch.setattr(module,'journal_directory',lambda *_:tmp_path)
    page=dict(page_record=dict(source_digest=report['records'][0]['source_sha256'],page_no='1'),
              geometry=dict(rotation_ccw=90,width=999,height=888))
    def read():return module.summary(tmp_path/'workspace.sqlite',7,'Blocco 1/test/artifacts','private-person-ref',page)
    result=read()
    assert result['status']=='HOLD' and result['visible_content'] is False
    assert result['vectors_on_white_raster'] is False and result['operational_state_unchanged']
    assert result['frame_pdf']['rotation_clockwise']==0 and result['ocr_frame_equivalence_claimed'] is False
    page['page_record']['source_digest']='b'*64
    assert read()['reason']=='physical_audit_source_changed'
    page['page_record']['source_digest']=report['records'][0]['source_sha256']
    report['records'][0]['nonwhite_pixels']=1;path.write_text(json.dumps(report))
    assert read()['reason']=='physical_audit_receipt_changed'
    report['records'][0]['receipt_sha256']=fingerprint({k:v for k,v in report['records'][0].items() if k not in ('receipt_sha256','reused')})
    path.write_text(json.dumps(report))
    assert read()['visible_content'] is True
    report['producer']='stale';path.write_text(json.dumps(report))
    assert read()['reason']=='physical_audit_stale'


def test_missing_audit_never_claims_white_or_visible(tmp_path,monkeypatch):
    monkeypatch.setattr(module,'journal_directory',lambda *_:tmp_path)
    result=module.summary(tmp_path/'workspace.sqlite',7,'lot','ref',{})
    assert result['status']=='HOLD' and result['visible_content'] is None
    assert result['vectors_on_white_raster'] is None
