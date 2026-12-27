"""Bridge preserves the sealed base job, verifies raw receipt files, and appends only diagnostics."""
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace import analysis_reanalysis_bridge as bridge
from core.workspace import analyze_documents as analysis
from core.workspace.analysis_request_recovery import output_root, SCHEMA as RECEIPT_SCHEMA
from core.workspace.geometry_recovery import predecessor, seal
from test_analysis_reanalysis import seal_fixture


def base_fixture(tmp_path,count=1):
    workspace=tmp_path/'ws.sqlite';db=sqlite3.connect(workspace);lot='Blocco 1/Test/artifacts';jid='job';policy='1'*64
    db.executescript('''CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('schema',1),('revision',5);
      CREATE TABLE lots(id,manifest);CREATE TABLE pages(lot,ref,doc,payload);CREATE TABLE document_projection(lot,doc,composition_key,projection_key);
      CREATE TABLE detail_projection(lot,ref,payload);CREATE TABLE parsed_entities(lot,ref,ordinal,payload);CREATE TABLE parsed_gaps(lot,ref,ordinal,payload);
      CREATE TABLE sources(lot,ref,id);CREATE TABLE ready_projection(lot,ref,entity_id,payload);''')
    db.execute('INSERT INTO lots VALUES(?,?)',(lot,'{}'))
    fixtures=[]
    for i in range(count):
        page,trace,identity,prior,receipt,_,_=seal_fixture();ref=f'p{i}';doc=f'doc{i}';page['page_ref']=ref;trace['identity']['page_ref']=ref
        trace['identity']['parsed_sha256']=trace['identity']['effective_sha256']=fingerprint(page)
        raw={k:v for k,v in page.items()if k not in ('entities','gaps')};db.execute('INSERT INTO pages VALUES(?,?,?,?)',(lot,ref,doc,json.dumps(raw)))
        db.execute('INSERT INTO document_projection VALUES(?,?,?,?)',(lot,doc,'c','p'))
        for table,field in (('parsed_entities','entities'),('parsed_gaps','gaps')):
            db.executemany(f'INSERT INTO {table} VALUES(?,?,?,?)',((lot,ref,n,json.dumps(e))for n,e in enumerate(page[field])))
        db.execute('INSERT INTO detail_projection VALUES(?,?,?)',(lot,ref,zlib.compress(json.dumps({'page':page}).encode())))
        fixtures.append((ref,doc,page,trace,prior,receipt))
    db.commit();db.close();home=analysis.block_dir(tmp_path,'Blocco 1');base=analysis.initialize(home/'analysis.sqlite')
    base.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)',(jid,'Blocco 1',5,policy,'COMPLETE_WITH_HOLD','a','a','{}'))
    raw_files=[]
    with analysis.snapshot(workspace) as live:
        for ref,doc,page,trace,prior,receipt in fixtures:
            pred=predecessor(live,lot,ref);identity={k:trace['identity'][k] for k in ('source_digest','layout_revision')};identity.update(page_sha=fingerprint(page),predecessor=pred)
            base.execute('INSERT INTO pages(job_id,lot,ref,doc,status,composition_key,projection_key,manifest_sha,source_digest,layout_revision,page_sha,predecessor_json,iteration_count) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(jid,lot,ref,doc,'HOLD','c','p',pred['lot_manifest_sha256'],identity['source_digest'],identity['layout_revision'],identity['page_sha'],json.dumps(pred),1))
            row=base.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(jid,lot,ref)).fetchone()
            items=[(k,trace[k])for k in bridge.semantic.TRACE_FIELDS]+[(k,v)for k in ('candidates','gaps')for v in trace[k]]+[('recovery_request',r)for r in prior['recovery_requests']]
            output=analysis.write_iteration(base,row,identity,policy,1,prior['summary'],items)
            request=prior['recovery_requests'][0];region=receipt['region']
            raw=seal(dict(schema=RECEIPT_SCHEMA,identity=dict(lot=lot,ref=ref,**identity,bbox=region['bbox'],bbox_normalized=region['bbox_normalized'],word_indices=region['word_indices'],page_no=1,roi_id=fingerprint(region),reason_codes=['test']),trace=dict(job_id=jid,iteration=1,output_digest=output,request_sha256=fingerprint(request)),status='PROPOSAL_REQUIRES_VISUAL_REVIEW',evidence=receipt['evidence'],expected_gaps=receipt['expected_gaps'],publication='none'))
            target=output_root(tmp_path,'Blocco 1')/'regions'/(ref+'.json');target.parent.mkdir(parents=True,exist_ok=True);target.write_text(json.dumps(raw),encoding='utf8');raw_files.append(target)
    base.commit();base.close();return workspace,home/'analysis.sqlite',raw_files


def run(tmp_path,workspace,**kwargs):
    return bridge.execute(workspace,tmp_path,'Blocco 1',**kwargs)


def test_real_trace_receipt_roundtrip_dry_run_and_append(tmp_path):
    workspace,base,_=base_fixture(tmp_path);before=workspace.read_bytes();base_before=base.read_bytes();target=base.with_name('reanalysis.sqlite')
    report=run(tmp_path,workspace,dry_run=True)
    assert report['decisions']=={'PROPOSAL_NEEDS_INDEPENDENT_PROOF':1} and not target.exists()
    r=run(tmp_path,workspace);assert r['counts']['RESULT']==1 and r['canonical_changes']==0
    with bridge.read_db(target) as db:
        result=bridge.decode(db.execute('SELECT result_json FROM results').fetchone()[0]);assert result['gap_transition_rollup'][0]['proposed_transition']=='UNCHANGED_PENDING_INDEPENDENT_PROOF'
        assert result['coverage_complete'] is False
    assert run(tmp_path,workspace)['counts']=={'ALREADY_REANALYZED':1}
    assert workspace.read_bytes()==before and base.read_bytes()==base_before


def test_resume_budget_and_new_receipt_chain(tmp_path):
    workspace,base,files=base_fixture(tmp_path,2);target=base.with_name('reanalysis.sqlite')
    assert run(tmp_path,workspace,max_pages=1)['status']=='PAUSED_BUDGET'
    r=run(tmp_path,workspace,max_pages=1);assert r['counts']['ALREADY_REANALYZED']==1 and r['counts']['RESULT']==1
    raw=json.loads(files[0].read_text(encoding='utf8'));raw.pop('checksum');raw['evidence']=dict(suggested_event=None,approval_required=True);files[0].with_name('p0-new.json').write_text(json.dumps(seal(raw)),encoding='utf8')
    r=run(tmp_path,workspace);assert r['counts']['RESULT']==1
    with bridge.read_db(target) as db:
        rows=db.execute("SELECT previous_output_digest,result_json FROM results WHERE ref='p0' ORDER BY created").fetchall();assert len(rows)==2
        assert rows[1]['previous_output_digest']==bridge.decode(rows[0]['result_json'])['output_digest']==bridge.decode(rows[1]['result_json'])['previous_reanalysis_digest']


def test_receipt_tampering_and_prior_evidence_tampering(tmp_path):
    workspace,base,files=base_fixture(tmp_path);old=files[0].read_text(encoding='utf8');raw=json.loads(old);raw['status']='forged';files[0].write_text(json.dumps(raw),encoding='utf8')
    r=run(tmp_path,workspace,dry_run=True);assert r['discovery']['INVALID_RECEIPT_FILE']==1 and not r['counts']
    files[0].write_text(old,encoding='utf8')
    with sqlite3.connect(base) as db:db.execute("UPDATE evidence SET payload_json='{}' WHERE kind='identity'")
    r=run(tmp_path,workspace,dry_run=True);assert not r['decisions'] and r['counts']['HOLD']==1


def test_predecessor_changed_holds(tmp_path):
    workspace,base,_=base_fixture(tmp_path)
    with sqlite3.connect(workspace) as db:db.execute('UPDATE document_projection SET projection_key="changed"');db.execute('UPDATE metadata SET value=6 WHERE key="revision"')
    r=run(tmp_path,workspace);assert r['counts']['HOLD']==1 and not r['decisions']
    with bridge.read_db(base.with_name('reanalysis.sqlite')) as db:assert bridge.decode(db.execute('SELECT result_json FROM results').fetchone()[0])['stop_reasons']==['frozen_document_or_manifest_changed']
