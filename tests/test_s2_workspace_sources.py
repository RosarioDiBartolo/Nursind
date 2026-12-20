"""Offline S2 acceptance: census, content identity, repair and ledger resume."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from core.documents import task_runtime
from core.documents.acquisition import DiskAcquisition
from core.documents.checkpoint_runtime import run_checkpoint_extract
from core.documents.pdf_sources import source_store
from core.drive.io_json import write_json
from core.drive.scan import runtime
from core.drive.scan.checkpoint_runtime import run_checkpoint_scan
from core.drive.scan.inventory import read_inventory, location
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.fingerprints import file_digest
from core.paths import build_pipeline_paths
from core.workspace.store import Workspace
from tests.test_document_tasks import make_pdf
from tests.test_scan_runtime import _report


def config(tmp_path):
    root=tmp_path/'runs'/'block'/'lot'/'artifacts'
    paths=build_pipeline_paths(repository_root=tmp_path,output_dir_stem=root)
    return SimpleNamespace(paths=paths, drive_root_id='root',step=lambda name: {'workers':2,'extract_workers':1})


def test_scan_checkpoint_resume_and_failed_refresh_preserve_inventory(tmp_path,monkeypatch):
    from core.drive import auth_service,drive_client
    cfg=config(tmp_path)
    employees=[{'id':key,'name':key,'mimeType':runtime.FOLDER_MIME} for key in ('a','b')]
    calls=[]
    fail={'b'}
    revisions={'a':'v1','b':'v1'}
    monkeypatch.setattr(auth_service,'load_creds',lambda:None)
    monkeypatch.setattr(drive_client,'get_drive_service',lambda _:object())
    monkeypatch.setattr(runtime,'get_root_name',lambda *_:'root')
    monkeypatch.setattr(runtime,'list_children',lambda *_:employees)
    def build(_creds,folder,*args,**kwargs):
        calls.append(folder['id'])
        if folder['id'] in fail:
            raise RuntimeError('transient')
        report=_report(folder)
        report['included'][0]['source_revision']=revisions[folder['id']]
        return report
    monkeypatch.setattr(runtime,'build_folder_report',build)
    assert run_checkpoint_scan(cfg)['status']=='warning'
    assert read_inventory(cfg.paths.pipeline_root,require_complete=False)['complete'] is False
    assert sorted(calls)==['a','b']
    calls.clear();fail.clear()
    assert run_checkpoint_scan(cfg)['status']=='ok'
    assert calls==['b']
    old=read_inventory(cfg.paths.pipeline_root)
    assert set(old['included'])=={'a-file','b-file'}
    assert not cfg.paths.scan_included_index.exists()
    calls.clear()
    assert run_checkpoint_scan(cfg)['status']=='ok'
    assert calls==[]
    # Only a complete refresh can remove a missing folder or confirm a new revision.
    employees[:]=employees[:1];fail.add('a');revisions['a']='v2'
    assert run_checkpoint_scan(cfg,mode=ExecutionMode.REFRESH)['status']=='warning'
    assert read_inventory(cfg.paths.pipeline_root,require_complete=False)['included']==old['included']
    with pytest.raises(ValueError,match='incomplete'):
        read_inventory(cfg.paths.pipeline_root)
    fail.clear()
    assert run_checkpoint_scan(cfg)['status']=='ok'
    current=read_inventory(cfg.paths.pipeline_root)
    assert set(current['included'])=={'a-file'}
    assert current['included']['a-file']['source_revision']=='v2'


def test_extract_recover_only_missing_pdf_without_ocr(tmp_path,monkeypatch):
    cfg=config(tmp_path)
    source=tmp_path/'original.pdf';source.write_bytes(make_pdf(1,rows=2))
    idx=cfg.paths.scan_included_index
    write_json(str(idx),{'root_id':'root','generated_at':'2026-01-01','employee_count':1,'files':{
        'local::a':{'file_id':'local::a','employee':'Synthetic','local':True,'drive_path':str(source),'file_name':'a.pdf','type':'file'}}})
    monkeypatch.setattr(task_runtime,'ProcessPoolExecutor',ThreadPoolExecutor)
    result=run_checkpoint_extract(cfg)
    assert result['status']=='ok'
    assert result['stats']['pages_executed']==1
    store=source_store(cfg.paths.pipeline_root)
    digest=file_digest(source)
    cached=store.resolve(digest)
    assert cached and cached.name==digest+'.pdf'
    before=next(cfg.paths.documents_dir.glob('docs/*.json')).read_bytes()
    # Repeated Resume is indexed, without touching Extract results.
    from core.documents import checkpoint_runtime
    monkeypatch.setattr(checkpoint_runtime,'run_extraction',lambda *a,**k:pytest.fail('OCR/Extract called'))
    assert run_checkpoint_extract(cfg)['status']=='ok'
    cached.unlink()
    repaired=run_checkpoint_extract(cfg,mode=ExecutionMode.VERIFY)
    assert repaired['status']=='ok'
    assert repaired['stats']['ocr_pages_executed']==0
    assert store.resolve(digest)
    assert next(cfg.paths.documents_dir.glob('docs/*.json')).read_bytes()==before
    source.unlink()
    assert store.resolve(digest)
    path,lot=location(cfg.paths.pipeline_root)
    assert Workspace(path).checkpoint_status(lot)['complete']


def test_duplicate_pdf_and_corrupt_input(tmp_path):
    a=tmp_path/'a.pdf';b=tmp_path/'b.pdf'
    a.write_bytes(make_pdf(1,rows=2));b.write_bytes(a.read_bytes())
    roots=[tmp_path/'runs'/'block'/name/'artifacts'/'documents' for name in ('one','two')]
    outcomes=[]
    for i,root in enumerate(roots):
        acq=DiskAcquisition(root/'.tasks/sources',None,Event(),out=root)
        doc={'file_id':f'local::{i}','local':True,'drive_path':str((a,b)[i])}
        outcomes.append(acq.acquire(doc))
        acq.release(doc)
    assert outcomes[0]['path']==outcomes[1]['path']
    assert len(list((tmp_path/'runs'/'sources').glob('*.pdf')))==1
    bad=tmp_path/'bad.pdf';bad.write_bytes(b'%PDF-corrupt')
    with pytest.raises(Exception):
        acq.acquire({'file_id':'local::bad','local':True,'drive_path':str(bad)})
    assert len(list((tmp_path/'runs'/'sources').glob('*.pdf')))==1
    assert Path(outcomes[0]['path']).is_file()


def test_local_refresh_changes_only_changed_source(tmp_path,monkeypatch):
    cfg=config(tmp_path)
    files={}
    for key in ('a','b'):
        pdf=tmp_path/(key+'.pdf');pdf.write_bytes(make_pdf(1,rows=2,title=key))
        files['local::'+key]={'file_id':'local::'+key,'employee':'Synthetic','local':True,'drive_path':str(pdf),'file_name':key+'.pdf'}
    write_json(str(cfg.paths.scan_included_index),{'root_id':'root','generated_at':'2026-01-01','employee_count':1,'files':files})
    monkeypatch.setattr(task_runtime,'ProcessPoolExecutor',ThreadPoolExecutor)
    assert run_checkpoint_extract(cfg)['stats']['pages_executed']==2
    from core.documents.checkpoint_runtime import resolve_document
    before=resolve_document(cfg.paths.pipeline_root,'local::b')
    previous=resolve_document(cfg.paths.pipeline_root,'local::a')
    Path(files['local::a']['drive_path']).write_bytes(make_pdf(2,rows=2,title='changed'))
    report=run_checkpoint_extract(cfg,mode=ExecutionMode.REFRESH)
    assert report['status']=='ok'
    assert report['stats']['pages_executed']==2
    assert resolve_document(cfg.paths.pipeline_root,'local::b')==before
    assert resolve_document(cfg.paths.pipeline_root,'local::a')['source_sha256']!=previous['source_sha256']
