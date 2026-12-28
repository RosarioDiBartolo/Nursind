import gzip
import json
import sqlite3

from api.ocr_readings import get
from core.pipeline.fingerprints import fingerprint, file_digest


def fixture(tmp_path):
    sha='a'*64; lot='Blocco 1/Test/artifacts'; ref='runs/Blocco 1/Test/artifacts/documents/docs/sample.json#p1';doc=ref.split('#')[0]
    ws=tmp_path/'.workspace.sqlite'
    with sqlite3.connect(ws) as db:
        db.execute('create table pages(lot,ref,number integer,doc)');db.execute('create table documents(lot,id,payload)')
        db.execute('insert into pages values(?,?,?,?)',(lot,ref,1,doc));db.execute('insert into documents values(?,?,?)',(lot,doc,json.dumps({'source_digest':sha})))
    root=tmp_path/'diagnostics'/'ocr-v6-medium-20261228';dest=root/'pages'/sha/'00001.json.gz';dest.parent.mkdir(parents=True)
    row={'sha256':sha,'physical_page':1,'aliases':[{'lot':lot}]};manifest=root/'manifest.jsonl.gz';manifest.write_bytes(gzip.compress(json.dumps(row).encode()+b'\n'))
    scope=root/'kaggle-plan-b'/'review-exclusion-20261228.json';scope.parent.mkdir();scope.write_text(json.dumps({'manifest_sha256':file_digest(manifest),'decisions':{sha+'-1':{'scope':'protected'}}}))
    reading=dict(schema='nursind.diagnostic_page_ocr.v1',pdf_sha256=sha,physical_page=1,input_manifest_row_sha256=fingerprint(row),producer={},producer_sha256=fingerprint({}),binding={'revision':3511,'current_review_evidence':True},frame={'rotation_ccw':0,'oriented_points':[100,200],'pdf_display_points':[100,200],'original_rgb_sha256':'b'*64},layout={'pages':[{'page_no':1,'rotation_ccw':0,'width':100,'height':200,'words':[{'text':'08:21','word_index':0,'confidence':72,'x0':10,'y0':20,'x1':25,'y1':40}],'lines':[]}]})
    reading['receipt_sha256']=fingerprint(reading);dest.write_bytes(gzip.compress(json.dumps(reading).encode()))
    return ws,lot,ref,dest,reading


def test_protected_receipt_read_only_bound_to_canonical_page(tmp_path):
    ws,lot,ref,dest,r=fixture(tmp_path)
    data=get(ws,'Blocco 1',3542,dict(lot=lot,ref=ref))
    assert data['status']=='AVAILABLE' and data['publication']=='DIAGNOSTIC_ONLY'
    assert data['source_scope']=='protected' and data['items'][0]['bbox']==[.1,.1,.25,.2]
    assert data['items'][0]['confidence']==72 and data['parser'] is None
    assert get(ws,'Blocco 1',3542,dict(lot=lot,ref=ref+'x'))['status']=='UNAVAILABLE'


def test_tampered_receipt_not_renderable(tmp_path):
    ws,lot,ref,dest,r=fixture(tmp_path)
    r['layout']['pages'][0]['words'][0]['text']='09:00';dest.write_bytes(gzip.compress(json.dumps(r).encode()))
    assert get(ws,'Blocco 1',3542,dict(lot=lot,ref=ref))['status']=='UNAVAILABLE'
