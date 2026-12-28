import json
from contextlib import closing
import sqlite3
import zlib

import pytest
from fastapi.testclient import TestClient
from api.analysis_history import AnalysisHistory,AnalysisHistoryError,SCHEMA
from api.inspector import Catalog
from api.server import create_app
from api.security import SecuritySettings
from core.pipeline.fingerprints import fingerprint,file_digest

BLOCK='Blocco 1';LOT=BLOCK+'/lot/artifacts';REF='runs/'+LOT+'/documents/docs/doc.json#p1';DOC=REF.split('#')[0]
BASE='/api/workspace/analysis/'


def fixture(tmp_path,*,sidecar=True):
    workspace=tmp_path/'.workspace.sqlite';source='a'*64;layout='b'*64;manifest={'parser':'test'};composition='c'*64;projection='d'*64
    spatial=dict(page_no=1,width=100,height=200,rotation_ccw=0)
    layout=fingerprint(spatial)
    page={'page_ref':REF,'page_record':{'source_digest':source,'page_no':1},'geometry':{'layout_revision':layout,**spatial},'integration_context':{'spatial_context':spatial,'page':{'source_digest':source}},'entities':[],'gaps':[]}
    with closing(sqlite3.connect(workspace)) as db:
        db.executescript('CREATE TABLE metadata(key,value); CREATE TABLE lots(id,artifacts,manifest); CREATE TABLE pages(lot,ref,doc); CREATE TABLE detail_projection(lot,ref,payload); CREATE TABLE document_projection(lot,doc,composition_key,projection_key);')
        db.execute("INSERT INTO metadata VALUES('revision',7)");db.execute('INSERT INTO lots VALUES(?,?,?)',(LOT,str(tmp_path/LOT),json.dumps(manifest)));db.execute('INSERT INTO pages VALUES(?,?,?)',(LOT,REF,DOC));db.execute('INSERT INTO detail_projection VALUES(?,?,?)',(LOT,REF,zlib.compress(json.dumps({'page':page}).encode())));db.execute('INSERT INTO document_projection VALUES(?,?,?,?)',(LOT,DOC,composition,projection));db.commit()
    path=tmp_path/'diagnostics/analyze-documents/blocco-1/analysis.sqlite'
    if not sidecar:return workspace,path,page
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db:
        db.executescript('''CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE jobs(job_id TEXT PRIMARY KEY,block TEXT,snapshot_revision INTEGER,policy_sha TEXT,status TEXT,created TEXT,updated TEXT,summary_json TEXT);
        CREATE TABLE pages(job_id,lot,ref,doc,status,source_digest,layout_revision,page_sha,predecessor_json,iteration_count,stop_reason,summary_json,composition_key,projection_key,manifest_sha,observed_revision,PRIMARY KEY(job_id,lot,ref));
        CREATE TABLE iterations(job_id,lot,ref,iteration,input_digest,output_digest,summary_json,PRIMARY KEY(job_id,lot,ref,iteration));
        CREATE TABLE evidence(job_id,lot,ref,iteration,evidence_id,kind,payload_json,PRIMARY KEY(job_id,lot,ref,iteration,evidence_id));''')
        db.execute('INSERT INTO metadata VALUES(?,?)',('schema',SCHEMA))
        for job,created in [('job-old','2026-01-01'),('job-a','2026-01-02')]:
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)',(job,BLOCK,7,'e'*64,'COMPLETE_ANALYSIS',created,created,json.dumps({'counts':{'HOLD':1}})))
            db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(job,LOT,REF,DOC,'HOLD',source,layout,fingerprint(page),'{"type":"parsed"}',2,'NO_PROGRESS','{"gaps":1}',composition,projection,fingerprint(manifest),7))
            for i in [0,1]:
                evidence=[('search',{'bbox':[.1,.2,.3,.4],'status':'NO_TOKEN_FOUND_IN_FROZEN_OCR'}),('gap',{'gap_id':'g','status':'OPEN'})];summary={'n':i};ids=[fingerprint([k,v])for k,v in evidence];digest=fingerprint({'summary':summary,'evidence_ids':sorted(ids)})
                db.execute('INSERT INTO iterations VALUES(?,?,?,?,?,?,?)',(job,LOT,REF,i,'f'*64,digest,json.dumps(summary)))
                db.executemany('INSERT INTO evidence VALUES(?,?,?,?,?,?,?)',[(job,LOT,REF,i,ident,k,json.dumps(v)) for ident,(k,v) in zip(ids,evidence)])
        db.commit()
    return workspace,path,page


def query(**k):return {'block':BLOCK,'job_id':'job-a','lot':LOT,'ref':REF,**k}


def test_read_only_history_exact_identity_pagination(tmp_path):
    workspace,path,page=fixture(tmp_path);before=(file_digest(workspace),file_digest(path));h=AnalysisHistory(workspace)
    assert h.get(BASE+'status',{'block':BLOCK})['job']['job_id']=='job-a'
    jobs=h.get(BASE+'jobs',dict(block=BLOCK,limit='1',offset='1'));assert jobs['total']==2 and jobs['jobs'][0]['job_id']=='job-old'
    pages=h.get(BASE+'pages',query(status='HOLD',limit='1'));assert pages['total']==1 and pages['pages'][0]['ref']==REF
    hist=h.get(BASE+'history',query(limit='1',offset='1'));assert hist['total']==2 and hist['iterations'][0]['iteration']==1 and hist['freshness']['overlay_allowed'];assert hist['page']['analysis_completion_is_coverage'] is False
    item=h.get(BASE+'iteration',query(iteration='0',kind='search',limit='1'));assert item['total']==1 and item['kind_counts']=={'gap':1,'search':1};assert item['iteration']['output_digest_status']=='verified_index';assert item['evidence'][0]['evidence_id_verified'];assert item['evidence'][0]['payload']['status']=='NO_TOKEN_FOUND_IN_FROZEN_OCR'
    assert (file_digest(workspace),file_digest(path))==before


def test_historical_job_and_exact_page_vs_mismatch(tmp_path):
    workspace,path,page=fixture(tmp_path);h=AnalysisHistory(workspace)
    with closing(sqlite3.connect(workspace)) as db:
        db.execute("UPDATE metadata SET value=8 WHERE key='revision'");db.commit()
    data=h.get(BASE+'history',query());assert data['job']['snapshot_status']=='historical' and data['freshness']['overlay_allowed'] and data['workspace_revision']==8
    with closing(sqlite3.connect(workspace)) as db:
        page['gaps']=[{'changed':True}];db.execute('UPDATE detail_projection SET payload=?',(zlib.compress(json.dumps({'page':page}).encode()),));db.commit()
    data=h.get(BASE+'iteration',query(iteration='0'));assert data['freshness']['layout_match'] and not data['freshness']['page_match'] and not data['freshness']['overlay_allowed'];assert data['evidence']


def test_missing_sidecar_and_untrusted_paths(tmp_path):
    workspace,path,_=fixture(tmp_path,sidecar=False);h=AnalysisHistory(workspace)
    assert h.get(BASE+'status',{'block':BLOCK})['state']=='NOT_STARTED';assert not path.exists()
    for params,code in [(dict(block='../../Blocco 1'),'analysis_unknown_block'),(dict(block='Blocco 2-input'),'analysis_unknown_block')]:
        with pytest.raises(AnalysisHistoryError,match=code):h.get(BASE+'status',params)
    with pytest.raises(AnalysisHistoryError,match='analysis_not_started'):h.get(BASE+'pages',query())


def test_invalid_history_seals_and_pagination(tmp_path):
    workspace,path,_=fixture(tmp_path);h=AnalysisHistory(workspace)
    for args,code in [(query(limit='201',iteration='0'),'analysis_invalid_limit'),(query(iteration='-1'),'analysis_invalid_iteration'),(query(lot='Blocco 2-input/lot/artifacts',iteration='0'),'analysis_invalid_lot'),(query(job_id='other',iteration='0'),'analysis_job_not_found')]:
        with pytest.raises(AnalysisHistoryError,match=code):h.get(BASE+'iteration',args)
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE evidence SET payload_json='{}' WHERE kind='search'");db.commit()
    with pytest.raises(AnalysisHistoryError,match='analysis_evidence_seal_mismatch'):h.get(BASE+'iteration',query(iteration='0',kind='search'))
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE iterations SET output_digest=?",('0'*64,));db.commit()
    with pytest.raises(AnalysisHistoryError,match='analysis_iteration_seal_mismatch'):h.get(BASE+'iteration',query(iteration='0',kind='gap'))


def test_pending_nullable_and_uncommitted_iteration(tmp_path):
    workspace,path,_=fixture(tmp_path);h=AnalysisHistory(workspace)
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE pages SET status='PENDING',source_digest=NULL,layout_revision=NULL,page_sha=NULL,predecessor_json=NULL,summary_json=NULL,iteration_count=0 WHERE job_id='job-a'");db.execute("DELETE FROM iterations WHERE job_id='job-a'");db.execute("DELETE FROM evidence WHERE job_id='job-a'");db.commit()
        p=h.get(BASE+'history',query());assert p['page']['status']=='PENDING' and p['page']['predecessor']=={} and not p['freshness']['overlay_allowed'];assert p['total']==0
        db.execute("INSERT INTO iterations VALUES(?,?,?,?,?,?,?)",('job-a',LOT,REF,0,'a'*64,'b'*64,'{}'))
        assert h.get(BASE+'history',query())['total']==0
        db.rollback()


def test_real_api_routes_get_only_and_private(tmp_path):
    workspace,path,_=fixture(tmp_path);before=(file_digest(workspace),file_digest(path));catalog=Catalog(tmp_path,fixture_roots={})
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings(),catalog=catalog),base_url='http://localhost') as client:
        resp=client.get(BASE+'status',params={'block':BLOCK});assert resp.status_code==200 and resp.headers['cache-control']=='private, no-store'
        resp=client.get(BASE+'history',params=query());assert resp.status_code==200 and resp.json()['freshness']['overlay_allowed']
        resp=client.get(BASE+'iteration',params=query(iteration='0'));assert resp.status_code==200 and resp.json()['iteration']['output_digest_status']=='verified_index'
        assert client.post(BASE+'status',json={'block':BLOCK}).status_code==405
        assert client.get(BASE+'status',params=dict(block='../')).status_code==404
        assert client.get(BASE+'status',params={'block':BLOCK},headers={'Origin':'https://example.invalid'}).status_code==403
    assert (file_digest(workspace),file_digest(path))==before


def test_catalog_sidecar_without_job_and_manifest_changed(tmp_path):
    workspace,path,page=fixture(tmp_path);h=AnalysisHistory(workspace)
    with closing(sqlite3.connect(workspace)) as db:
        db.execute('UPDATE lots SET manifest=?',(json.dumps({'parser':'updated'}),));db.commit()
    result=h.get(BASE+'history',query());assert result['freshness']['page_match'] and not result['freshness']['manifest_match'] and not result['freshness']['overlay_allowed']
    with closing(sqlite3.connect(path)) as db:
        db.execute('DELETE FROM jobs');db.commit()
    assert h.get(BASE+'status',{'block':BLOCK})['state']=='NOT_STARTED'


def test_compressed_evidence_and_expansion_limit(tmp_path,monkeypatch):
    workspace,path,_=fixture(tmp_path);h=AnalysisHistory(workspace)
    with closing(sqlite3.connect(path)) as db:
        db.execute("INSERT INTO metadata VALUES('evidence_encoding','json-or-zlib-v1')")
        rows=db.execute("SELECT rowid,payload_json FROM evidence WHERE kind='search'").fetchall()
        for rowid,raw in rows:db.execute('UPDATE evidence SET payload_json=? WHERE rowid=?',(zlib.compress(raw.encode()),rowid))
        db.commit()
    item=h.get(BASE+'iteration',query(iteration='0',kind='search'));assert item['evidence'][0]['evidence_id_verified']
    import api.analysis_history as mod
    monkeypatch.setattr(mod,'MAX_JSON',8)
    with pytest.raises(AnalysisHistoryError):h.get(BASE+'iteration',query(iteration='0',kind='search'))
    with pytest.raises(AnalysisHistoryError,match='decompression_invalid'):mod._evidence_text(zlib.compress(b'123456789'),mod.EVIDENCE_ENCODING)
    with pytest.raises(AnalysisHistoryError,match='encoding_invalid'):mod._evidence_text(zlib.compress(b'{}'),'json')


def test_thumbnail_expected_source_layout_exact():
    from api.analysis_history import assert_thumbnail_binding
    layout={'page_no':1,'width':100,'height':200,'rotation_ccw':90};payload={'extraction':{'source_sha256':'a'*64},'layout':{'pages':[layout]}}
    q={'expected_source_sha256':'a'*64,'expected_layout_revision':fingerprint(layout)}
    assert_thumbnail_binding(payload,q,'semantic','ocr')
    with pytest.raises(AnalysisHistoryError,match='identity_changed'):assert_thumbnail_binding(payload,{**q,'expected_source_sha256':'b'*64},'semantic','ocr')
    with pytest.raises(AnalysisHistoryError,match='binding_invalid'):assert_thumbnail_binding(payload,q,'raw','ocr')
    bad={**layout,'rotation_ccw':None}
    with pytest.raises(AnalysisHistoryError,match='geometry_unknown'):assert_thumbnail_binding({**payload,'layout':{'pages':[bad]}},{**q,'expected_layout_revision':fingerprint(bad)},'semantic','ocr')


def test_large_trusted_manifest_fingerprint_without_relaxing_evidence_limit(tmp_path):
    import api.analysis_history as mod
    workspace,path,page=fixture(tmp_path);h=AnalysisHistory(workspace)
    manifest={'parser':'test','large_document_hash_map':'x'*(mod.MAX_JSON+100)};raw=json.dumps(manifest)
    with closing(sqlite3.connect(workspace)) as db:
        db.execute('UPDATE lots SET manifest=?',(raw,));db.commit()
    with closing(sqlite3.connect(path)) as db:
        db.execute('UPDATE pages SET manifest_sha=?',(fingerprint(manifest),));db.commit()
    result=h.get(BASE+'history',query());assert result['freshness']['manifest_match'] and result['freshness']['overlay_allowed']
    with pytest.raises(AnalysisHistoryError,match='analysis_payload_invalid'):mod._json(raw)
    with closing(sqlite3.connect(workspace)) as db:
        db.execute('UPDATE lots SET manifest=?',('{broken',));db.commit()
    result=h.get(BASE+'history',query());assert not result['freshness']['manifest_match'] and not result['freshness']['overlay_allowed'] and result['iterations']


def test_omitted_legacy_orientation_keeps_history_without_overlay(tmp_path):
    from api.analysis_history import assert_thumbnail_binding
    workspace,path,page=fixture(tmp_path);h=AnalysisHistory(workspace);del page['geometry']['rotation_ccw']
    with closing(sqlite3.connect(workspace)) as db:
        db.execute('UPDATE detail_projection SET payload=?',(zlib.compress(json.dumps({'page':page}).encode()),));db.commit()
    with closing(sqlite3.connect(path)) as db:
        db.execute('UPDATE pages SET page_sha=?',(fingerprint(page),));db.commit()
    result=h.get(BASE+'history',query());assert result['freshness']['status']=='orientation_unverified' and result['freshness']['page_match'] and not result['freshness']['orientation_known'] and not result['freshness']['overlay_allowed'] and result['iterations']
    layout={'page_no':1,'width':100,'height':200};payload={'extraction':{'source_sha256':'a'*64},'layout':{'pages':[layout]}}
    assert_thumbnail_binding(payload,{},'semantic','ocr') # existing unbound thumbnail remains unchanged
    with pytest.raises(AnalysisHistoryError,match='geometry_unknown'):assert_thumbnail_binding(payload,{'expected_source_sha256':'a'*64,'expected_layout_revision':fingerprint(layout)},'semantic','ocr')
