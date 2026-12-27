import json
from contextlib import closing
import sqlite3
import zlib
import pytest
from api.analysis_history import AnalysisHistory,AnalysisHistoryError
from api.inspector import Catalog
from api.server import create_app
from api.security import SecuritySettings
from fastapi.testclient import TestClient
from core.pipeline.fingerprints import fingerprint,file_digest
from test_analysis_history_api import fixture,query,BASE,BLOCK,LOT,REF


def bridge_fixture(tmp_path):
    workspace,path,page=fixture(tmp_path);ledger=path.with_name('reanalysis.sqlite')
    with closing(sqlite3.connect(path)) as db:base=db.execute("select output_digest from iterations where job_id='job-a' and iteration=1").fetchone()[0]
    result=dict(schema='nursind.analysis_reanalysis.v1',status='REANALYZED_EVIDENCE_ONLY',publication='none',canonical_changes=0,coverage_complete=False,identity=dict(lot=LOT,ref=REF,source_digest='a'*64,layout_revision='b'*64,page_sha=fingerprint(page),predecessor={'type':'parsed'}),prior_job_id='job-a',prior_iteration=1,prior_output_digest=base,receipt_decisions=[],searches=[{'search_id':'s','coordinate_space':'upright_layout_normalized_top_left','search_bbox':[.1,.1,.2,.2]}],derived_hypotheses=[],gap_transitions=[],gap_transition_rollup=[{'gap_id':'g','proposed_transition':'OPEN','canonical_unchanged':True}],candidate_changes=[{'candidate_id':'c','previous_state':'UNRESOLVED','next_state':'HOLD_OR_PROPOSAL_PENDING','canonical_unchanged':True}],stop_reasons=[])
    result['output_digest']=fingerprint(result);stim='c'*64;rid=fingerprint(['job-a',LOT,REF,stim]);policy='d'*64
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript('''CREATE TABLE metadata(key,value); CREATE TABLE runs(run_id,base_job_id,block,policy_sha,created,updated,status,summary_json); CREATE TABLE results(result_id,run_id,base_job_id,lot,ref,base_output_digest,policy_sha,stimulus_digest,previous_result_id,previous_output_digest,observed_revision,source_digest,layout_revision,page_sha,predecessor_json,receipt_witnesses_json,status,output_digest,result_json,created);''')
        db.executemany('INSERT INTO metadata VALUES(?,?)',[('schema','nursind.analysis_reanalysis_bridge.v1'),('evidence_encoding','json-or-zlib-v1')]);db.execute('INSERT INTO runs VALUES(?,?,?,?,?,?,?,?)',('run','job-a',BLOCK,policy,'2026-01-03','2026-01-03','COMPLETE','{}'))
        db.execute('INSERT INTO results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(rid,'run','job-a',LOT,REF,base,policy,stim,None,None,7,'a'*64,'b'*64,fingerprint(page),'{"type":"parsed"}','[]',result['status'],result['output_digest'],zlib.compress(json.dumps(result).encode()),'2026-01-03'));db.commit()
    return workspace,path,ledger,rid,result


def test_bridge_exact_result_pagination_and_readonly(tmp_path):
    workspace,path,ledger,rid,result=bridge_fixture(tmp_path);before=tuple(file_digest(p)for p in (workspace,path,ledger));h=AnalysisHistory(workspace)
    index=h.get(BASE+'reanalysis',query());assert index['total']==1 and index['results'][0]['result_id']==rid and index['publication']=='none'
    data=h.get(BASE+'reanalysis/result',query(result_id=rid,section='candidate_changes',limit='1'));assert data['reanalysis']['seal_status']=='verified' and data['reanalysis']['base_seal_status']=='verified_index';assert data['items'][0]['canonical_unchanged'];assert data['reanalysis']['receipt_seal_status']=='no_receipt_witness';assert data['summary']['canonical_changes']==0 and not data['physical_overlay_allowed'];assert data['section_counts']['searches']==1
    assert tuple(file_digest(p)for p in (workspace,path,ledger))==before
    catalog=Catalog(tmp_path,fixture_roots={})
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings(),catalog=catalog),base_url='http://localhost') as client:
        resp=client.get(BASE+'reanalysis/result',params=query(result_id=rid,section='gap_transition_rollup'));assert resp.status_code==200 and resp.json()['items'][0]['gap_id']=='g'
        assert client.post(BASE+'reanalysis',json=query()).status_code==405


def test_bridge_result_and_base_seals_fail_closed(tmp_path):
    workspace,path,ledger,rid,result=bridge_fixture(tmp_path);h=AnalysisHistory(workspace)
    with closing(sqlite3.connect(ledger)) as db:
        result['candidate_changes'][0]['next_state']='INVENTED';db.execute('UPDATE results SET result_json=?',(json.dumps(result),));db.commit()
    with pytest.raises(AnalysisHistoryError,match='output_seal_mismatch'):h.get(BASE+'reanalysis/result',query(result_id=rid))
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE iterations SET output_digest=? WHERE iteration=1",('0'*64,));db.commit()
    with pytest.raises(AnalysisHistoryError,match='base_seal_mismatch'):h.get(BASE+'reanalysis',query())


def test_bridge_no_result_and_missing_witness(tmp_path):
    workspace,path,ledger,rid,result=bridge_fixture(tmp_path);h=AnalysisHistory(workspace)
    witness={'receipt_sha256':'a'*64,'normalized_sha256':'b'*64,'file_sha256':'c'*64,'file':str(tmp_path/'diagnostics/missing.json')}
    result['receipt_decisions']=[{'receipt_sha256':'a'*64,'receipt_normalized_digest':'b'*64,'status':'HOLD'}];result['output_digest']=fingerprint({k:v for k,v in result.items() if k!='output_digest'})
    with closing(sqlite3.connect(ledger)) as db:
        db.execute('UPDATE results SET result_json=?,receipt_witnesses_json=?,output_digest=?',(json.dumps(result),json.dumps([witness]),result['output_digest']));db.commit()
    data=h.get(BASE+'reanalysis/result',query(result_id=rid,section='receipt_witnesses'));assert data['reanalysis']['receipt_seal_status']=='historical_or_unverified' and not data['physical_overlay_allowed'];assert data['items'][0]['file_seal_status']=='unavailable' and 'file' not in data['items'][0]
    with closing(sqlite3.connect(ledger)) as db:db.execute('DELETE FROM results');db.commit()
    assert h.get(BASE+'reanalysis',query())['state']=='NO_RESULT'
