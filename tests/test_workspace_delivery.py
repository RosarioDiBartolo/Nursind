"""Delivery group consistency, stale projections, and Drive upload checkpoints."""
from pathlib import Path
from copy import deepcopy
from types import SimpleNamespace
import hashlib
import sys

import pytest

from core.workspace.store import Workspace
from core.workspace.delivery import build_group, read_receipt, MANIFEST
from core.workspace.delivery_cli import status_group, select_groups
from core.workspace.delivery_drive import publish_group, bind, FOLDER
from core.pipeline.fingerprints import file_digest
from core.drive.io_json import write_json
from test_semantic_pipeline import publish, publish_parsed
from core.semantic.publication import read_documents


def fixture(tmp_path):
    block=tmp_path/'Block'
    roots=[block/'City'/f'part{i}'/'artifacts' for i in (1,2)]
    ws=Workspace(tmp_path/'.workspace.sqlite')
    from conftest import declare_lot
    for i,root in enumerate(roots,1):
        # Distinct file IDs for two lots of the same employee. Use a parser
        # fixture with both punches, then exercise a real manual correction.
        card=f'card{i}'
        publish(root,resolved=True,card=card,employee='Test')
        publish_parsed(root)
        lot=root.relative_to(tmp_path).as_posix()
        ws.import_lot(lot,root)
        write_json(str(root/'scan/included.index.json'),dict(root_id=f'root{i}',files={
            card:dict(file_name=card+'.pdf',employee='Test',employee_id=f'e{i}',drive_path=f'City/Test/{card}.pdf')}))
        write_json(str(root/'documents/included_documents.index.json'),dict(files={
            card:dict(outputs=dict(doc_json=f'docs/{card}.json'))}))
        write_json(str(root/'documents/excluded_documents.index.json'),dict(files={}))
        declare_lot(block, f'City/part{i}', f'root{i}', delivery_group='City', counting_rule='M P N')
    group,=select_groups(tmp_path,block)
    return ws,block,roots,group


def test_group_delivery_reuses_reports_and_detects_manual_change(tmp_path):
    ws,block,roots,group=fixture(tmp_path)
    target=block/'Consegna-v2'/'City'
    lot=roots[0].relative_to(tmp_path).as_posix()
    assert select_groups(tmp_path,block,lot)==[group]
    initial=build_group(ws,tmp_path,block,group,target=target)
    assert initial['lots']==[r.relative_to(tmp_path).as_posix() for r in roots]
    assert initial['ready_events']==4
    assert initial['employees_recomputed']==1
    assert initial['partial_group'] is False
    assert status_group(ws,tmp_path,block,group)['local']=='current'
    (target/'note.txt').write_text('keep')
    skipped=build_group(ws,tmp_path,block,group,target=target)
    assert skipped['status']=='unchanged' and skipped['employees_recomputed']==0
    before=read_receipt(target)
    # A revision in another scope does not invalidate this delivery group.
    with ws.transaction(write=True) as db:
        ws._record(db,'unrelated_fixture_change','unrelated/lot')
    assert status_group(ws,tmp_path,block,group)['local']=='current'
    unrelated=build_group(ws,tmp_path,block,group,target=target)
    assert unrelated['status']=='unchanged' and unrelated['employees_recomputed']==0
    assert read_receipt(target)['fingerprint']==before['fingerprint']
    doc,=read_documents(roots[0],'parsed')
    ref=doc['pages'][0]['page_ref']
    ws.set_page_state(lot,ref,'COMPLETE')
    assert status_group(ws,tmp_path,block,group)['local']=='outdated'
    after=build_group(ws,tmp_path,block,group,target=target)
    assert after['employees_recomputed']==0
    assert after['files']['conteggi.xlsx']==before['files']['conteggi.xlsx']
    assert after['files']['conteggi.pdf']==before['files']['conteggi.pdf']
    assert (target/'note.txt').read_text()=='keep'
    assert status_group(ws,tmp_path,block,group)['local']=='current'
    with ws.transaction(write=True) as db:
        db.execute("UPDATE lots SET projection_policy='obsolete' WHERE id=?",(lot,))
    assert status_group(ws,tmp_path,block,group)['local']=='blocked'
    with pytest.raises(ValueError,match='policy changed'):
        build_group(ws,tmp_path,block,group,target=target)
    assert read_receipt(target)['fingerprint']==after['fingerprint']


def test_delivery_rejects_projection_disagreement(tmp_path):
    ws,block,roots,group=fixture(tmp_path)
    lot=roots[0].relative_to(tmp_path).as_posix()
    with ws.transaction(write=True) as db:
        db.execute('DELETE FROM ready_projection WHERE lot=?',(lot,))
    with pytest.raises(ValueError,match='Timbrature diverse'):
        build_group(ws,tmp_path,block,group,target=block/'Consegna-v2'/'City')
    assert not (block/'Consegna-v2'/'City').exists()


def test_delivery_rejects_incomplete_checkpoint_scope(tmp_path):
    from core.pipeline.checkpoint_plan import WorkKey, WorkUnit
    from core.workspace.delivery import group_identity
    ws, _, roots, group = fixture(tmp_path)
    lot = roots[0].relative_to(tmp_path).as_posix()
    unit = WorkUnit(WorkKey("parse_documents", "doc"), "pdf", "v1", "config")
    with ws.checkpoints(lot) as store:
        store.register_plan([unit])
        with ws.transaction() as db:
            with pytest.raises(ValueError, match="Checkpoint incompleto"):
                group_identity(ws, db, tmp_path, group)
        store.confirm(store.claim("parse_documents")[0], {})
    with ws.transaction() as db:
        identity = group_identity(ws, db, tmp_path, group)
    assert identity["identity"]["lots"][0]["checkpoint_revision"] == ws.checkpoint_status(lot)["revision"]


class FakeDrive:
    def __init__(self):
        self.items={'root':dict(id='root',name='Consegna-v2',mimeType=FOLDER,parents=[]),
                    'city':dict(id='city',name='City',mimeType=FOLDER,parents=['root'])}
        self.writes=[]
        self.ids=0
        self.fail_after_write=False

    def files(self):
        return self

    def list(self,**kwargs):
        parent=kwargs['q'].split("'")[1]
        return SimpleNamespace(execute=lambda:dict(files=[deepcopy(f) for f in self.items.values() if parent in f['parents']]))

    def get(self,fileId,**kwargs):
        return SimpleNamespace(execute=lambda:deepcopy(self.items[fileId]))

    def generateIds(self,**kwargs):
        self.ids+=1
        return SimpleNamespace(execute=lambda:dict(ids=[f'new{self.ids}']))

    def create(self,body,media_body=None,**kwargs):
        def run():
            item=dict(body,version='1',mimeType=body.get('mimeType','application/octet-stream'))
            if media_body is not None:
                item['md5Checksum']=hashlib.md5(Path(media_body.filename).read_bytes()).hexdigest()
            self.items[item['id']]=item
            self.writes.append(('create',item['id']))
            if self.fail_after_write:
                self.fail_after_write=False
                raise RuntimeError('interrupted after write')
            return deepcopy(item)
        return SimpleNamespace(execute=run)

    def update(self,fileId,media_body,**kwargs):
        def run():
            item=self.items[fileId]
            item.update(md5Checksum=hashlib.md5(Path(media_body.filename).read_bytes()).hexdigest(),
                        version=str(int(item['version'])+1))
            self.writes.append(('update',fileId))
            return deepcopy(item)
        return SimpleNamespace(execute=run)


def test_drive_publication_adopts_existing_id_resumes_and_detects_conflict(tmp_path,monkeypatch):
    # Avoid credentials, network and optional google client dependency in CI.
    fake_http=SimpleNamespace(MediaFileUpload=lambda filename,**kw:SimpleNamespace(filename=filename))
    monkeypatch.setitem(sys.modules,'googleapiclient.http',fake_http)
    drive=FakeDrive()
    bind(tmp_path,'root')
    folder=tmp_path/'Consegna-v2'/'City'
    folder.mkdir(parents=True)
    (folder/'conteggi.csv').write_text('new')
    receipt=dict(fingerprint='one',files={'conteggi.csv':file_digest(folder/'conteggi.csv')})
    write_json(str(folder/MANIFEST),receipt)
    drive.items['existing']=dict(id='existing',name='conteggi.csv',parents=['city'],
        mimeType='text/csv',md5Checksum=hashlib.md5(b'old').hexdigest(),version='1')
    with pytest.raises(ValueError,match='adopt-existing'):
        publish_group(drive,tmp_path,'City',folder,receipt)
    assert drive.writes==[]
    drive.fail_after_write=True
    with pytest.raises(RuntimeError,match='interrupted'):
        publish_group(drive,tmp_path,'City',folder,receipt,adopt=True)
    assert ('update','existing') in drive.writes
    # Manifest create succeeded before interruption; retry must not duplicate it.
    result=publish_group(drive,tmp_path,'City',folder,receipt,adopt=True)
    assert result['status']=='published' and result['uploaded']==0
    assert len(drive.writes)==2
    drive.items['existing']['md5Checksum']=hashlib.md5(b'external').hexdigest()
    with pytest.raises(ValueError,match='modificato esternamente'):
        publish_group(drive,tmp_path,'City',folder,receipt,adopt=True)
    assert len(drive.writes)==2
