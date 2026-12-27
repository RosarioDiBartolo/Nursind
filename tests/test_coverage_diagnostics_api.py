import json
from hashlib import sha256
from contextlib import closing
import sqlite3
import zlib

from fastapi.testclient import TestClient
from api.analysis_history import AnalysisHistory
from api.coverage_diagnostics import visual_producer, MAX_ITEMS
from api.inspector import Catalog
from api.server import create_app
from api.security import SecuritySettings
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace import coverage_obligations as cov,global_parser_replay as replay
from pathlib import Path

BLOCK='Blocco 1';LOT=BLOCK+'/lot/artifacts';REF='runs/'+LOT+'/documents/docs/doc.json#p1';DOC=REF.split('#')[0]
ROUTE='/api/workspace/analysis/coverage-diagnostics'
QUERY=dict(block=BLOCK,lot=LOT,ref=REF)


def fixture(tmp):
    root=tmp;workspace=root/'.workspace.sqlite';source='a'*64;layout=dict(page_no=1,width=100,height=200,rotation_ccw=0,words=[]);revision=fingerprint(layout)
    page=dict(page_ref=REF,page_record=dict(source_digest=source,page_no=1),geometry=dict(layout_revision=revision,rotation_ccw=0,width=100,height=200),integration_context=dict(page=dict(source_digest=source),spatial_context=layout),entities=[],gaps=[],quality=dict(functional_state='READY'))
    detail=dict(page=page);raw=cov.pack(detail);detailsha=sha256(raw).hexdigest()
    with closing(sqlite3.connect(workspace)) as db:
        db.executescript('CREATE TABLE metadata(key,value); CREATE TABLE lots(id,artifacts,manifest); CREATE TABLE pages(lot,ref,doc); CREATE TABLE detail_projection(lot,ref,payload); CREATE TABLE document_projection(lot,doc,composition_key,projection_key); CREATE TABLE sources(lot,ref,id,kind,origin,active,payload);')
        db.execute("INSERT INTO metadata VALUES('revision',7)");db.execute('INSERT INTO lots VALUES(?,?,?)',(LOT,str(root/LOT),json.dumps({'parser':'test'})));db.execute('INSERT INTO pages VALUES(?,?,?)',(LOT,REF,DOC));db.execute('INSERT INTO detail_projection VALUES(?,?,?)',(LOT,REF,raw));db.execute('INSERT INTO document_projection VALUES(?,?,?,?)',(LOT,DOC,'c'*64,'d'*64));db.commit()
    visual=root/'diagnostics/visual-coverage-v1-rev7/all.sqlite';visual.parent.mkdir(parents=True)
    vs=dict(policy='visual-coverage.v1',revision=7,block=None,producer=visual_producer())
    vi=dict(source_digest=source,page_no=1,layout_revision=revision,page_key=fingerprint([LOT,REF]),rotation_ccw=0,width=100,height=200)
    vr=dict(policy='visual-coverage.v1',identity=vi,status='CANDIDATES',frame_bound=True,coordinate_frame=cov.FRAME,coverage_complete_claimed=False,counts={'no_token_ink':1},candidates=[dict(kind='no_token_ink',scope='attendance_context',status='OPEN',bbox=[.1,.2,.3,.4],evidence={'raw_text':'PRIVATE'})],limits=[],raster_status='glyph_runs')
    with closing(sqlite3.connect(visual)) as db:
        db.executescript('create table meta(key,value);create table pages(lot,ref,status,detail_sha,payload)');db.execute('insert into meta values(?,?)',('seal',json.dumps(vs)));db.execute('insert into pages values(?,?,?,?,?)',(LOT,REF,vr['status'],detailsha,cov.pack(vr)));db.commit()
    parser=root/'diagnostics/global-parser-replay/b1.sqlite';parser.parent.mkdir(parents=True)
    rs=dict(revision=7,selection=BLOCK,schema=replay.SCHEMA,replay_code=file_digest(Path(replay.__file__)),parser=replay.current_parser(),composition=replay.POLICY,documents=10,pages=20)
    delta=dict(before=0,after=2,added_occurrences=2,removed_occurrences=0,semantic_changed_ids=['private-id'],gap_before=fingerprint([]),gap_after=fingerprint(['new']),state_before='READY')
    receipt=dict(source_digest=source,publication='PROPOSAL_ONLY',candidate_digest='c'*64,source_rows_digest=fingerprint([]),receipts=[dict(ref=REF,source_digest=source,layout_revision=revision,baseline_detail_sha=fingerprint(detail),candidate_detail_sha='d'*64,sources=[],effective=delta)])
    with closing(sqlite3.connect(parser)) as db:
        db.executescript('create table meta(key,value);create table documents(lot,doc,status,pages,receipt,candidate,details)');db.execute('insert into meta values(?,?)',('identity',json.dumps(rs)));db.execute('insert into documents values(?,?,?,?,?,?,?)',(LOT,DOC,'REPLAYED',1,cov.pack(receipt),None,None));db.commit()
    obligations=root/'diagnostics/coverage-obligations-v1/full.sqlite';obligations.parent.mkdir(parents=True)
    seal=dict(schema=cov.SCHEMA,revision=7,block=None,producer=cov.policy_digest(),visual=[vs],replay=[rs]);identity=cov.binding(LOT,REF,page)
    items=[dict(reason='no_token_ink',producer='VISUAL',status='OPEN',proposal='HOLD_EVIDENCE_REQUIRED',bbox=[.1,.2,.3,.4],trace={'raw':'SECRET'})]+[dict(reason='page_coverage_unattested',producer='COVERAGE_CONTRACT',status='INDETERMINATE',proposal='HOLD',bbox=None) for _ in range(65)]
    obj=dict(identity=identity,status='UNRESOLVED',coverage_complete_claimed=False,publication='PROPOSAL_ONLY',obligations=items)
    with closing(sqlite3.connect(obligations)) as db:
        db.executescript('create table meta(key,value);create table pages(lot,ref,status,detail_sha,payload)');db.execute('insert into meta values(?,?)',('seal',json.dumps(seal)));db.execute('insert into pages values(?,?,?,?,?)',(LOT,REF,obj['status'],detailsha,cov.pack(obj)));db.commit()
    return workspace,visual,parser,obligations,vr


def test_exact_diagnostics_route_no_raw_or_mutation(tmp_path):
    workspace,visual,parser,obligations,_=fixture(tmp_path);paths=[workspace,visual,parser,obligations];before=list(map(file_digest,paths));catalog=Catalog(tmp_path,fixture_roots={})
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings(),catalog=catalog),base_url='http://localhost') as client:
        res=client.get(ROUTE,params={**QUERY,'path':'C:/tmp/evil.sqlite'});assert res.status_code==200 and res.headers['cache-control']=='private, no-store'
        d=res.json();assert d['visual']['status']=='CANDIDATES' and d['freshness']['overlay_allowed'];assert d['visual']['items'][0]['bbox']==[.1,.2,.3,.4]
        assert d['replay']['status']=='REPLAYED' and d['replay']['delta']['added_occurrences']==2 and d['replay']['delta']['semantic_changed']==1
        assert d['obligations']['total']==66 and d['obligations']['listed']==MAX_ITEMS and d['obligations']['items'][0]['bbox']==[.1,.2,.3,.4]
        assert not d['coverage_complete_claimed'] and not d['visual']['blank_verified'] and not d['obligations']['no_candidates_is_blank'];assert 'PRIVATE' not in res.text and 'SECRET' not in res.text and 'private-id' not in res.text
        assert client.post(ROUTE,json=QUERY).status_code==405
        assert client.get(ROUTE,params={**QUERY,'lot':'Blocco 2-input/lot/artifacts'}).status_code==400
        assert client.get(ROUTE,params={**QUERY,'ref':'no-such-page'}).status_code==404
        assert client.get(ROUTE,params=QUERY,headers={'Origin':'https://example.invalid'}).status_code==403
    assert list(map(file_digest,paths))==before


def test_hold_pending_missing_and_stale_never_overlay(tmp_path):
    ws,v,r,o,vr=fixture(tmp_path);h=AnalysisHistory(ws)
    vr.update(frame_bound=False,status='HOLD',coordinate_frame='pdf_raster_normalized_top_left_unbound',limits=['orientation_or_layout_unbound'])
    with closing(sqlite3.connect(v)) as db:db.execute("update pages set status='HOLD',payload=?",(cov.pack(vr),));db.commit()
    d=h.get(ROUTE,QUERY);assert d['visual']['status']=='HOLD' and not d['freshness']['overlay_allowed'];assert d['visual']['items'][0]['bbox'] is None and d['obligations']['items'][0]['bbox'] is None
    with closing(sqlite3.connect(v)) as db:db.execute('delete from pages');db.commit()
    with closing(sqlite3.connect(r)) as db:db.execute('delete from documents');db.commit()
    o.unlink()
    d=h.get(ROUTE,QUERY);assert d['visual']['status']=='PENDING' and d['replay']['status']=='PENDING' and d['obligations']['status']=='NOT_RUN'
    with closing(sqlite3.connect(ws)) as db:db.execute("update metadata set value=8 where key='revision'");db.commit()
    d=h.get(ROUTE,QUERY);assert d['visual']['status']=='NOT_RUN' and d['replay']['status']=='STALE' and not d['freshness']['overlay_allowed']



def test_exact_detail_seal_and_no_candidates_not_blank(tmp_path):
    ws,v,r,o,vr=fixture(tmp_path);h=AnalysisHistory(ws)
    vr.update(candidates=[],status='INDETERMINATE',counts={})
    with closing(sqlite3.connect(v)) as db:
        db.execute("update pages set status='INDETERMINATE',payload=?",(cov.pack(vr),));db.commit()
    d=h.get(ROUTE,QUERY);assert d['visual']['candidate_count']==0 and not d['visual']['blank_verified']
    with closing(sqlite3.connect(v)) as db:
        db.execute("update pages set detail_sha='other'");db.commit()
    d=h.get(ROUTE,QUERY);assert d['visual']['status']=='STALE' and not d['freshness']['overlay_allowed'] and d['obligations']['items'][0]['bbox'] is None
