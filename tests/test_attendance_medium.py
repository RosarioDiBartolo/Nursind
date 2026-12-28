import gzip
import json
import sqlite3

import pytest

from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace.attendance_medium import archive_index, load_receipt
from core.workspace.attendance_preview import build_preview
from core.workspace.attendance_queue import run_pass
from test_attendance_preview import workspace_fixture


def archive_fixture(tmp, source):
    raw = json.loads(source.read_bytes())
    layout = raw['layout']['pages'][0]
    digest = raw['extraction']['source_sha256']
    root = tmp/'medium'
    root.mkdir()
    row = dict(sha256=digest,physical_page=1,aliases=[dict(lot='lot')])
    manifest = root/'manifest.jsonl.gz'
    manifest.write_bytes(gzip.compress((json.dumps(row)+'\n').encode()))
    scope = dict(manifest_sha256=file_digest(manifest),decisions={f'{digest}-1':dict(scope='eligible')})
    (root/'kaggle-plan-b').mkdir()
    (root/'kaggle-plan-b/review-exclusion-20261228.json').write_text(json.dumps(scope))
    layout = dict(layout,rotation_ccw=0)
    # Bind to the original, unmodified layout, not the normalized new one.
    old = raw['layout']['pages'][0]
    producer = dict(model='fixture')
    rec = dict(schema='nursind.diagnostic_page_ocr.v1',pdf_sha256=digest,physical_page=1,
               input_manifest_row_sha256=fingerprint(row),producer=producer,producer_sha256=fingerprint(producer),
               binding=dict(current_review_evidence=False,geometry=dict(layout_revision=fingerprint(old))),
               frame=dict(rotation_ccw=0,oriented_points=[595,842],layout_revision=fingerprint(old),original_rgb_sha256='a'*64),
               layout=dict(pages=[layout]))
    rec['receipt_sha256'] = fingerprint(rec)
    path = root/'pages'/digest/'00001.json.gz'
    path.parent.mkdir(parents=True)
    path.write_bytes(gzip.compress(json.dumps(rec).encode()))
    return root,path,old,digest


def test_medium_to_effective_preview_and_resume_without_repeating_ocr(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    root,path,old,digest = archive_fixture(tmp_path,source)
    receipt = path.read_bytes()
    before = ws.page('lot',ref)
    result,_ = build_preview(ws.path,'lot',doc,[ref],medium_archive=root)
    assert result['pages'][0]['delta']['after']==4
    assert result['pages'][0]['medium_delta'] is not None
    assert result['medium'][ref]['previous_layout']==fingerprint(old)
    assert path.read_bytes()==receipt and ws.page('lot',ref)==before
    report,_ = run_pass(ws.path,root,limit=1)
    assert report['processed']==1
    again,_ = run_pass(ws.path,root,limit=1)
    assert again['processed']==0 and again['reused']==1


def test_receipt_rejects_reviewed_and_tampered_layout(tmp_path):
    _,_,_,source = workspace_fixture(tmp_path)
    root,path,old,digest = archive_fixture(tmp_path,source)
    index = archive_index(root)
    with pytest.raises(ValueError,match='protected'):
        load_receipt(index,digest,1,'lot',old,reviewed=True)
    rec = json.loads(gzip.decompress(path.read_bytes()))
    rec['layout']['pages'][0]['words'][0]['text']='changed'
    path.write_bytes(gzip.compress(json.dumps(rec).encode()))
    with pytest.raises(ValueError,match='invalid'):
        load_receipt(index,digest,1,'lot',old)


def test_inactive_review_still_protects_medium_page(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    root,_,_,_ = archive_fixture(tmp_path,source)
    with sqlite3.connect(ws.path) as db:
        db.execute('insert into sources values(?,?,?,?,?,?,?)',
                   ('historical-review','lot',ref,'review','fixture','{}',0))
    with pytest.raises(ValueError,match='protected'):
        build_preview(ws.path,'lot',doc,[ref],medium_archive=root)
