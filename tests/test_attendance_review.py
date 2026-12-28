from contextlib import closing
from types import SimpleNamespace
import sqlite3

import pytest

from core.pipeline.fingerprints import file_digest
from core.workspace import attendance_review as adapter, page_reprocess_review as review
from core.workspace.attendance_preview import build_preview
from core.workspace.page_reprocess import PageReprocessJobs
from test_attendance_preview import workspace_fixture


def test_archived_preview_enters_existing_visual_review_without_ocr(tmp_path,monkeypatch,caplog):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    report,_ = build_preview(ws.path,'lot',doc,[ref])
    manager = PageReprocessJobs(ws,SimpleNamespace(lots={'lot':source.parents[2]}),tmp_path/'jobs')
    source_info = dict(pdf=tmp_path/'sources'/(report['source_digest']+'.pdf'),document=source,
                       doc_json='docs/card.json',source_sha256=report['source_digest'])
    for module in (adapter,review):
        monkeypatch.setattr(module,'resolve_document',lambda *a:source_info)
        monkeypatch.setattr(module,'load_approved',lambda *a:{})
    before = ws.page('lot',ref)
    raw_hash = file_digest(source)
    request = dict(lot='lot',ref=ref,expected_revision=report['revision'],attendance_preview=True)
    with caplog.at_level('INFO'):
        staged = adapter.stage_review(manager,request)
        assert adapter.stage_review(manager,request)==staged
    assert staged['publication']=='shadow' and staged['proposal_ref']==staged['job_id']
    result = review.build_review(manager,staged['job_id'])
    assert len(result['additions'])==4 and result['eligible_for_visual_review']
    assert 'publish review proposal only' in caplog.text and 'reused=1' in caplog.text
    assert ws.page('lot',ref)==before and file_digest(source)==raw_hash
    assert not list((tmp_path/'jobs').rglob('approval-*.json'))
    with pytest.raises(ValueError):
        adapter.stage_review(manager,dict(request,expected_revision=report['revision']-1))
    with closing(adapter.replay.ro(ws.path)) as db:
        assert adapter.replay.revision(db)==report['revision']
        with sqlite3.connect(tmp_path/'.workspace.sqlite') as copied:
            db.backup(copied)
    # Exercise the actual Explorer POST and subsequent existing review GET.
    from fastapi.testclient import TestClient
    from api.server import create_app
    from api.security import SecuritySettings
    from api.inspector import Catalog
    catalog = Catalog(tmp_path,fixture_roots={'lot':source.parents[2]})
    app = create_app(tmp_path,tmp_path/'api-state',SecuritySettings(),catalog=catalog)
    with TestClient(app,base_url='http://localhost') as client:
        response = client.post('/api/workspace/page-reprocess',json=request)
        assert response.status_code==202, response.text
        view = client.get('/api/workspace/page-reprocess/review',params={'job_id':response.json()['job_id']})
        assert view.status_code==200 and len(view.json()['additions'])==4
        assert client.post('/api/workspace/page-reprocess',json=dict(request,attendance_preview=False)).status_code==409
        assert client.post('/api/workspace/page-reprocess',json=request,headers={'Origin':'https://example.invalid'}).status_code==403
