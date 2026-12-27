import copy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace import projection as p
from core.workspace.parser_gap_admission import make_manifest
from core.workspace.parser_gap_proofs import manifest_packet_id
from core.workspace.scoped_parser import SCHEMA,METADATA_CONTRACT,verify_scope_manifest,scoped_page_proofs


def mock_manifest():
    key='doc';ref='doc#p1';document=dict(document_id=key,pages=[dict(page_ref=ref)])
    digest=fingerprint(document);descriptor=dict(parser_version='1',code_fingerprint='1'*64,calendar_year=2026,engines={})
    run=dict(descriptor,config={},status='complete',run_id='run',parser_fingerprint=fingerprint([descriptor,{}]))
    receipt=dict(previous_generation='old',previous_digest='2'*64,digest=digest,input_fingerprint='3'*64,run=run,patch='prior',parse=[ref],reuse=[])
    scope=dict(schema=SCHEMA,documents={key:receipt},base_generation='old',predecessor_generation='old',predecessor_parser_revision='prev')
    info=dict(document_hashes={key:digest},scoped_parser=scope,parser_revision=fingerprint(['prev',scope]))
    info['generation']=fingerprint([SCHEMA,'old',info['parser_revision'],info['document_hashes']])
    return info,document,ref


def test_legacy_key_exact_and_new_proof_key():
    assert p.LEGACY_COMPATIBLE
    digest='a'*64;src=[dict(id='source',active=True),dict(id='inactive',active=False)]
    key=fingerprint([p.LEGACY_COMPOSITION,digest,['source']])
    assert p.identities(digest,src)==(key,fingerprint([key,p.LEGACY_PROJECTION]))
    assert p.identities(digest,src,proof_packets=True)!=p.identities(digest,src)
    assert p.compatible_projection_policy(p.LEGACY_POLICY) and p.compatible_projection_policy(p.POLICY)


def test_unknown_future_policy_fails_closed(monkeypatch):
    monkeypatch.setattr(p,'LEGACY_COMPATIBLE',False)
    assert not p.compatible_projection_policy(p.LEGACY_POLICY)
    assert p.identities('a'*64,[])==p.identities('a'*64,[],proof_packets=True)


def test_metadata_scope_no_new_parser_origin_and_explicit_authority():
    old,doc,ref=mock_manifest();verify_scope_manifest(old)
    candidate=copy.deepcopy(doc);candidate['pages'][0]['metadata']='proof'
    packet=dict(page_ref=ref,packet_id='4'*64)
    new=make_manifest(old,'doc',candidate,[packet],'5'*64)
    verify_scope_manifest(new)
    assert scoped_page_proofs(new,'doc')==scoped_page_proofs(old,'doc')
    assert new['scoped_parser']['documents']['doc']['parse']==[]
    assert new['scoped_parser']['documents']['doc']['contract']==METADATA_CONTRACT
    assert manifest_packet_id(old,ref) is None and manifest_packet_id(new,ref)==packet['packet_id']
    assert p.proof_document(new,'doc') and not p.proof_document(old,'doc')
    with pytest.raises(ValueError,match='prior_protected'):make_manifest(old,'doc',candidate,[dict(packet,page_ref='doc#p2')],'5'*64)


def test_empty_parse_not_allowed_for_unknown_contract():
    old,doc,ref=mock_manifest();scope=old['scoped_parser'];scope['documents']['doc']['parse']=[]
    old['parser_revision']=fingerprint([scope['predecessor_parser_revision'],scope])
    old['generation']=fingerprint([SCHEMA,scope['predecessor_generation'],old['parser_revision'],old['document_hashes']])
    with pytest.raises(ValueError,match='Corrupt scoped'):verify_scope_manifest(old)


def test_two_lot_rollback_before_commit_pointer_recovery(tmp_path,monkeypatch):
    from pathlib import Path
    from core.workspace import parser_gap_admission as a
    from core.workspace.store import Workspace,dump
    from core.drive.io_json import write_json,load_json
    from core.workspace.scoped_parser import recover_scoped
    from core.semantic.source import pending_path
    runs=tmp_path/'runs';runs.mkdir();ws=Workspace(runs/'.workspace.sqlite');ws.initialize()
    roots={lot:runs/lot for lot in ('Blocco 1/A/artifacts','Blocco 1/B/artifacts')}
    with ws.transaction(write=True) as db:
        for lot,root in roots.items():
            (root/'parsed').mkdir(parents=True)
            old=dict(generation='old-'+lot)
            db.execute('insert into lots values(?,?,?,?)',(lot,dump(old),str(root),p.LEGACY_POLICY))
            write_json(str(root/'parsed/run_manifest.json'),old)
    plan=dict(revision=0,packets=[dict(lot=lot) for lot in roots]);plan['id']=fingerprint(plan)
    dry=dict(revision=0,documents=[dict(lot=lot) for lot in roots]);dry['id']=fingerprint(dry)
    def prepare(ws,db,lot,*args,**kw):
        from core.workspace.parsed import active
        return dict(lot=lot,old=active(db,lot),info=dict(generation='new-'+lot),counts={'covered':1})
    def apply(ws,db,item):
        db.execute('update lots set manifest=? where id=?',(dump(item['info']),item['lot']))
    monkeypatch.setattr(a,'prepared',prepare);monkeypatch.setattr(a,'apply_prepared',apply)
    with pytest.raises(RuntimeError,match='before_commit'):
        a.publish_batch(ws,roots,plan,dry,lot_source_digests={lot:'fixture' for lot in roots},
                        external_check=lambda db,roots:None,interrupt_after_pending=True)
    with ws.transaction() as db:
        assert ws._revision(db)==0 and db.execute('select count(*) from changes').fetchone()[0]==0
        assert all(pending_path(root).exists() for root in roots.values())
    for lot,root in roots.items():
        assert recover_scoped(root)==dict(generation='old-'+lot)
        assert not pending_path(root).exists() and load_json(str(root/'parsed/run_manifest.json'))['generation']=='old-'+lot
