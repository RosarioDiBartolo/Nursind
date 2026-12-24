"""A removed Drive PDF can remain explicitly in the lot by verified identity."""
from concurrent.futures import ThreadPoolExecutor
import json

import pytest

from core.documents import acquisition, task_runtime, checkpoint_runtime
from core.documents.collection.runtime import collect_pdfs
from core.documents.pdf_sources import source_store
from core.documents.retained_sources import read_retained, include_retained, NAME, SCHEMA
from core.drive import auth_service, drive_client
from core.drive.io_json import write_json
from core.drive.scan import runtime
from core.drive.scan.checkpoint_runtime import run_checkpoint_scan
from core.drive.scan.inventory import read_inventory
from core.drive.scan.scan_service import revision
from core.pipeline.checkpoint_modes import ExecutionMode
from tests.test_collect_pdfs import inventory, remote
from tests.test_document_tasks import make_pdf


def test_retained_pdf_preserves_file_identity_and_existing_ocr(tmp_path, monkeypatch):
    monkeypatch.setattr(task_runtime,'ProcessPoolExecutor',ThreadPoolExecutor)
    key='removed_pdf'
    cfg=inventory(tmp_path,{key:dict(employee='synthetic',file_name='card.pdf',
                                    source_revision=revision(dict(id=key,version='1')),type='file')})
    calls,_=remote(monkeypatch,{key:make_pdf(1,rows=4)})
    root=cfg.paths.pipeline_root
    assert collect_pdfs(cfg)['status']=='ok'
    assert checkpoint_runtime.run_checkpoint_extract(cfg)['status']=='ok'
    old=checkpoint_runtime.resolve_document(root,key)
    raw=old['document'].read_bytes()
    item=dict(read_inventory(root)['included'][key],file_id=key,local=False,
              reason='retained_local_source',type='file',source_revision='retained:'+old['source_sha256'])
    write_json(str(root/'scan'/NAME),dict(schema=SCHEMA,root_id=cfg.drive_root_id,files={key:item}))
    monkeypatch.setattr(drive_client,'get_drive_service',lambda _:object())
    monkeypatch.setattr(runtime,'get_root_name',lambda *_:'test')
    monkeypatch.setattr(runtime,'list_children',lambda *_:[])
    assert run_checkpoint_scan(cfg,mode=ExecutionMode.REFRESH)['status']=='ok'
    retained=read_inventory(root)
    assert retained['included'][key]['source_revision']==item['source_revision']
    assert retained['report']['retained_local_total']==1
    assert retained['report']['included_total']==1
    monkeypatch.setattr(auth_service,'load_creds',lambda:pytest.fail('retained PDF contacted Drive'))
    monkeypatch.setattr(acquisition,'download_into',lambda *a,**k:pytest.fail('retained PDF downloaded'))
    assert collect_pdfs(cfg)['status']=='ok'
    monkeypatch.setattr(checkpoint_runtime,'run_extraction',lambda *a,**k:pytest.fail('retained PDF OCR repeated'))
    revised=checkpoint_runtime.run_checkpoint_extract(cfg)
    assert revised['status']=='ok' and revised['stats']['ocr_pages_executed']==0
    now=checkpoint_runtime.resolve_document(root,key)
    assert now['source_sha256']==old['source_sha256'] and now['source_revision']==item['source_revision']
    assert now['document'].read_bytes()==raw and calls==[key]
    assert run_checkpoint_scan(cfg)['stats']['reused']==1
    # A missing cache is an explicit failure, never an attempt to resurrect remote bytes.
    source_store(root).path(old['source_sha256']).unlink()
    with pytest.raises(ValueError,match='retained_pdf_missing'):
        read_retained(root,cfg.drive_root_id)


def test_live_inventory_wins_over_retention():
    retained={'x':{'reason':'retained_local_source'}}
    data={'included':{'x':{'reason':None}},'filtered':{},'report':{}}
    result=include_retained(data,retained)
    assert result['included']['x']['reason'] is None
    assert result['report']['retained_local_total']==0
