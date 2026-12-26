"""Scoped D9 keeps a mixed lot honest and fails closed before touching sources."""
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace
import zlib

import pytest
from core.pipeline.fingerprints import fingerprint, file_digest
from core.events.extraction.versioning import document_fingerprint
from core.workspace import scoped_parser as scope
from core.workspace.store import Workspace, dump
from test_parser_compatibility import fixture, run


def test_scope_manifest_keeps_global_base_and_other_document(tmp_path):
    a=fixture(tmp_path); old=a['manifest']; old['parser_revision']='base'; old['document_hashes']['other']='unchanged'; old['parser']['document_fingerprints']['other']='old-input'
    req=dict(documents={'doc.json':dict(previous_digest=old['document_hashes']['doc.json'],candidate_digest='new-hash',input_fingerprint='input',parse=['doc.json#p2'],reuse=['doc.json#p1','doc.json#p3'])},run=a['current'],patch=a['patch'])
    info=scope._scope_manifest(old,req,dict(old['document_hashes'],**{'doc.json':'new-hash'}))
    assert info['parser']==old['parser']; assert info['document_hashes']['other']=='unchanged'
    assert set(info['scoped_parser']['documents'])=={'doc.json'}
    assert info['scoped_parser']['documents']['doc.json']['run']==req['run']
    scope.verify_scope_manifest(info)
    with pytest.raises(ValueError,match='already has'):
        scope._scope_manifest(info,req,info['document_hashes'])
    info['scoped_parser']['documents']['doc.json']['digest']='fabricated'
    with pytest.raises(ValueError,match='Corrupt'):
        scope.verify_scope_manifest(info)


def test_projection_equivalence_only_known_zero_default():
    def detail(coverage):
        return zlib.compress(json.dumps(dict(page={},coverage=coverage)).encode()), []
    old=detail({'ready':0}); new=detail({'ready':0,'dismissed_manual_observations':0})
    assert scope._unchanged_projection(old,new)
    assert not scope._unchanged_projection(old,detail({'ready':0,'dismissed_manual_observations':1}))
    assert not scope._unchanged_projection(old,detail({'ready':1}))
    assert not scope._unchanged_projection(old,detail({'ready':0,'another_field':0}))


@pytest.mark.parametrize('bad,reason', [('mixed','unknown_or_mixed_page_origin'),('input','document_input_changed'),('overlay','approved OCR overlay')])
def test_target_ancestry_input_overlay_fail_closed(tmp_path,monkeypatch,bad,reason):
    base=fixture(tmp_path); root=tmp_path; (root/'documents').mkdir(); raw=root/'documents/doc.json'; pdf=root/'source.pdf';pdf.write_bytes(b'fixture exact bytes');h=file_digest(pdf)
    old=base['manifest']; previous=base['doc']; row=base['row']; payload=base['payload']; payload['extraction']={'source_sha256':h}; previous['source_digest']=h
    for p in previous['pages']:
        p['page_record']['source_file_id']='example'
    old['parser']['document_fingerprints']['doc.json']=document_fingerprint(row,payload,str(root/'documents'))
    target=deepcopy(previous); old['document_hashes']['doc.json']=fingerprint(previous)
    if bad=='mixed':
        previous['pages'][0]['page_record']['parser_run']=run('c');old['document_hashes']['doc.json']=fingerprint(previous)
    if bad=='input':payload['document']['full_text']='changed'
    raw.write_text(json.dumps(payload))
    req=dict(documents={'doc.json':dict(previous_digest=fingerprint(previous),candidate_digest=fingerprint(target),parse=['doc.json#p2'],reuse=['doc.json#p1','doc.json#p3'],input_fingerprint=old['parser']['document_fingerprints']['doc.json'])},run=base['current'],patch=base['patch'])
    ws=SimpleNamespace(_baseline=lambda *a,**k:([previous],old),_sources=lambda *a:[])
    monkeypatch.setattr(scope,'resolve_document',lambda *a:dict(document=raw,pdf=pdf,source_sha256=h))
    monkeypatch.setattr(scope,'validate_document',lambda d:d)
    recovery={'example':[{}]} if bad=='overlay' else {'unrelated':[{}]}
    with pytest.raises(ValueError,match=reason):
        scope._validate_document(ws,None,'lot',old,req,target,{'example':row},recovery,root)


def publication_fixture(tmp_path,monkeypatch):
    root=tmp_path/'artifacts'; (root/'parsed').mkdir(parents=True); ws=Workspace(tmp_path/'mini.sqlite');ws.initialize(); lot='lot'
    old={'storage':'sqlite','generation':'base','extract_inventory':'inventory','parser':{},'document_hashes':{}}
    pointer=root/'parsed/run_manifest.json';scope.write_json(str(pointer),old)
    with ws.transaction(write=True) as db:db.execute('INSERT INTO lots VALUES(?,?,?,?)',(lot,dump(old),str(root),'policy'))
    monkeypatch.setattr(scope,'location',lambda root:(ws.path,lot));monkeypatch.setattr(scope,'verify_inputs',lambda *a,**k:[])
    monkeypatch.setattr(scope,'load_approved',lambda *a:{});monkeypatch.setattr(scope,'inventory_token',lambda *a:'inventory')
    monkeypatch.setattr(scope,'require_complete',lambda *a:None);monkeypatch.setattr(scope,'_validate_request',lambda *a:{})
    return root,ws,old,pointer


def test_interrupted_transaction_rolls_back_without_pointer_advance(tmp_path,monkeypatch):
    root,ws,old,pointer=publication_fixture(tmp_path,monkeypatch)
    def fail(ws,db,lot,*a):
        db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump({'generation':'not-committed'}),lot))
        raise RuntimeError('interrupted')
    monkeypatch.setattr(scope,'_apply',fail)
    with pytest.raises(RuntimeError,match='interrupted'):scope.promote_scoped(root,{}, {})
    assert json.loads(pointer.read_text())==old
    assert not scope.pending_path(root).exists()
    with ws.transaction() as db:assert scope.active(db,'lot')==old


def test_interrupted_pointer_recovers_committed_generation(tmp_path,monkeypatch):
    root,ws,old,pointer=publication_fixture(tmp_path,monkeypatch);new=dict(old,generation='new',scoped_parser={'documents':{}})
    def commit(ws,db,lot,*a):
        db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump(new),lot));return new
    monkeypatch.setattr(scope,'_apply',commit);write=scope.write_json
    def fail_pointer(path,payload):
        if Path(path)==pointer:raise OSError('interrupted pointer')
        write(path,payload)
    monkeypatch.setattr(scope,'write_json',fail_pointer)
    with pytest.raises(OSError,match='interrupted pointer'):scope.promote_scoped(root,{}, {})
    assert scope.pending_path(root).exists() and json.loads(pointer.read_text())==old
    monkeypatch.setattr(scope,'write_json',write)
    assert scope.recover_scoped(root)==new and json.loads(pointer.read_text())==new
    assert not scope.pending_path(root).exists()


def test_normal_parse_blocks_scoped_generation_before_initializing(tmp_path,monkeypatch):
    from core.semantic import parse_checkpoints
    root=tmp_path/'artifacts';(root/'parsed').mkdir(parents=True)
    scope.write_json(str(root/'parsed/run_manifest.json'),{'scoped_parser':{'documents':{'doc':{}}}})
    monkeypatch.setattr(parse_checkpoints,'location',lambda root:(tmp_path/'must-not-create.sqlite','lot'))
    cfg=SimpleNamespace(paths=SimpleNamespace(pipeline_root=root),step=lambda name:{})
    with pytest.raises(ValueError,match='explicit mixed-origin migration'):parse_checkpoints.run_parse(cfg)
    assert not (tmp_path/'must-not-create.sqlite').exists()
