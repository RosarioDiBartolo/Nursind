"""Bridge preserves the sealed base job, verifies raw receipt files, and appends only diagnostics."""
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace import analysis_reanalysis_bridge as bridge
from core.workspace import analyze_documents as analysis
from core.workspace.analysis_request_recovery import output_root, SCHEMA as RECEIPT_SCHEMA, policy as raw_policy, atomic_requests, make_identity, intersection, box
from core.workspace.geometry_recovery import predecessor, seal
from test_analysis_reanalysis import seal_fixture


def base_fixture(tmp_path,count=1,*,derived=False,unlinked=False,existing=False,ink=False,residual=False):
    workspace=tmp_path/'ws.sqlite';db=sqlite3.connect(workspace);lot='Blocco 1/Test/artifacts';jid='job';policy='1'*64
    db.executescript('''CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('schema',1),('revision',5);
      CREATE TABLE lots(id,manifest);CREATE TABLE pages(lot,ref,doc,payload);CREATE TABLE document_projection(lot,doc,composition_key,projection_key);
      CREATE TABLE detail_projection(lot,ref,payload);CREATE TABLE parsed_entities(lot,ref,ordinal,payload);CREATE TABLE parsed_gaps(lot,ref,ordinal,payload);
      CREATE TABLE sources(lot,ref,id);CREATE TABLE ready_projection(lot,ref,entity_id,payload);''')
    db.execute('INSERT INTO lots VALUES(?,?)',(lot,'{}'))
    fixtures=[]
    for i in range(count):
        page,trace,identity,prior,receipt,_,cid=seal_fixture(existing=existing);ref=f'p{i}';doc=f'doc{i}';page['page_ref']=ref;page['integration_context']['page']['page_no']=1;trace['identity']['page_ref']=ref
        req=prior['recovery_requests'][0];req['reason_codes']=['test'];req['request_id']=fingerprint([req['source_digest'],req['layout_revision'],req['bbox'],req['word_indices']])
        if derived:
            c=next(c for c in trace['candidates']if c['candidate_id']==cid);c.update(kind='OCR_TOKEN_RECOVERY',reason='low_confidence',lane_id=None);prior['recovery_requests']=[];prior['summary']['recovery_request_count']=0
        if residual:
            prior['recovery_requests']=[]
            prior['summary']['recovery_request_count']=0
        if unlinked:
            for search in trace['searches']:search['candidate_ids']=[c for c in search['candidate_ids']if c!=cid]
        trace['identity']['parsed_sha256']=trace['identity']['effective_sha256']=fingerprint(page)
        raw={k:v for k,v in page.items()if k not in ('entities','gaps')};db.execute('INSERT INTO pages VALUES(?,?,?,?)',(lot,ref,doc,json.dumps(raw)))
        db.execute('INSERT INTO document_projection VALUES(?,?,?,?)',(lot,doc,'c','p'))
        for table,field in (('parsed_entities','entities'),('parsed_gaps','gaps')):
            db.executemany(f'INSERT INTO {table} VALUES(?,?,?,?)',((lot,ref,n,json.dumps(e))for n,e in enumerate(page[field])))
        db.execute('INSERT INTO detail_projection VALUES(?,?,?)',(lot,ref,zlib.compress(json.dumps({'page':page}).encode())))
        fixtures.append((ref,doc,page,trace,prior,receipt,cid))
    db.commit();db.close();home=analysis.block_dir(tmp_path,'Blocco 1');base=analysis.initialize(home/'analysis.sqlite')
    base.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)',(jid,'Blocco 1',5,policy,'COMPLETE_WITH_HOLD','a','a','{}'))
    raw_files=[]
    with analysis.snapshot(workspace) as live:
        for ref,doc,page,trace,prior,receipt,cid in fixtures:
            pred=predecessor(live,lot,ref);identity={k:trace['identity'][k] for k in ('source_digest','layout_revision')};identity.update(page_sha=fingerprint(page),predecessor=pred)
            base.execute('INSERT INTO pages(job_id,lot,ref,doc,status,composition_key,projection_key,manifest_sha,source_digest,layout_revision,page_sha,predecessor_json,iteration_count) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(jid,lot,ref,doc,'HOLD','c','p',pred['lot_manifest_sha256'],identity['source_digest'],identity['layout_revision'],identity['page_sha'],json.dumps(pred),1))
            row=base.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(jid,lot,ref)).fetchone()
            items=[(k,trace[k])for k in bridge.semantic.TRACE_FIELDS]+[(k,v)for k in ('candidates','gaps')for v in trace[k]]+[('recovery_request',r)for r in prior['recovery_requests']]
            output=analysis.write_iteration(base,row,identity,policy,1,prior['summary'],items)
            groups={'searches':[trace['searches']],'candidates':trace['candidates'],'gaps':trace['gaps'],'recovery_request':prior['recovery_requests']}
            atoms=atomic_requests(groups,identity,layout=page['integration_context']['spatial_context'] if residual else None)
            if residual:request,candidate,search=next((q,c,s) for q,c,s in atoms if c and c['kind']=='PARSER_RESIDUAL' and c['word_indices']==[2])
            elif ink:request,candidate,search=next((q,c,s)for q,c,s in atoms if s and s['kind']=='expected_punch_lane' and not c)
            else:request,candidate,search=next((q,c,s)for q,c,s in atoms if c and c['candidate_id']==cid)
            ri=make_identity(lot,ref,page,identity,request,candidate,search)
            gap_claims=[dict(gap_id=g['gap_id'],gap_sha256=g.get('gap_fingerprint'))for g in trace['gaps']if g['gap_id'] in request['gap_ids'] and box(g.get('bbox')) and intersection(ri['bbox_normalized'],g['bbox'])>0]
            ri['gap_ids']=[g['gap_id']for g in gap_claims]
            raw=seal(dict(schema=RECEIPT_SCHEMA,policy=raw_policy(),identity=ri,trace=dict(job_id=jid,iteration=1,output_digest=output,request_sha256=fingerprint(request)),strategy='LOCAL_OCR',status='PROPOSAL_REQUIRES_VISUAL_REVIEW',readings=[dict(variant='raw',text='E 07:55'),dict(variant='contrast',text='E 07:55')],evidence=receipt['evidence'],expected_gaps=gap_claims,publication='none'))
            if ink:
                raw.pop('checksum');raw.update(strategy='CHECK_LOCAL_INK',status='NO_GLYPH_LIKE_INK_UNVERIFIED',readings=[],evidence=dict(ink_receipt=dict(glyph_like_ink=False,scope='not_proof_of_absence'),suggested_event=None,approval_required=True));raw=seal(raw)
            target=output_root(tmp_path,'Blocco 1')/'regions'/(ref+'.json');target.parent.mkdir(parents=True,exist_ok=True);target.write_text(json.dumps(raw),encoding='utf8');raw_files.append(target)
    base.commit();base.close();return workspace,home/'analysis.sqlite',raw_files


def run(tmp_path,workspace,**kwargs):
    return bridge.execute(workspace,tmp_path,'Blocco 1',**kwargs)


def test_high_confidence_residual_reanalysis_stays_proposal(tmp_path,monkeypatch):
    import test_analysis_reanalysis as fixture
    original=fixture.page_fixture
    def page_fixture():
        page=original('06510',99)
        page['quality']['functional_state']='REVIEW_REQUIRED'
        return page
    monkeypatch.setattr(fixture,'page_fixture',page_fixture)
    workspace,base,_=base_fixture(tmp_path,residual=True)
    report=run(tmp_path,workspace)
    assert report['decisions']=={'PROPOSAL_NEEDS_INDEPENDENT_PROOF':1}
    assert report['canonical_changes']==0
    assert run(tmp_path,workspace)['counts']=={'ALREADY_REANALYZED':1}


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


def test_derived_atom_excludes_existing_physical_event(tmp_path):
    workspace,base,_=base_fixture(tmp_path,derived=True,existing=True)
    report=run(tmp_path,workspace)
    assert report['decisions']=={'REPRESENTED_PHYSICAL_HINT':1}
    with bridge.read_db(base.with_name('reanalysis.sqlite')) as db:
        result=bridge.decode(db.execute('SELECT result_json FROM results').fetchone()[0]);d=result['receipt_decisions'][0]
        assert d['child_lineage']['parent_persisted'] is False and d['current_event_ids']==['event:old'] and result['canonical_changes']==0
        assert all(g['canonical_status']!='CLOSED' for g in result['gap_transitions'])
        assert any(c['next_state'] in ('REPRESENTED','REPRESENTED_HINT_PENDING_INDEPENDENT_PROOF') for c in result['candidate_changes'] if c['candidate_id'] in d['candidate_ids'])


def test_derived_unlinked_token_held_no_invented_date(tmp_path):
    workspace,_,_=base_fixture(tmp_path,derived=True,unlinked=True)
    report=run(tmp_path,workspace,dry_run=True)
    assert report['decisions']=={'HOLD':1} and report['decision_reasons']=={'child_candidate_without_bound_row_search':1}


def test_expanded_atomic_region_rejected_even_with_new_raw_seal(tmp_path):
    workspace,_,files=base_fixture(tmp_path,derived=True);raw=json.loads(files[0].read_text(encoding='utf8'));raw.pop('checksum');i=raw['identity'];i['bbox_normalized'][2]+=.01;i['bbox'][2]+=.01*400;i['roi_id']=fingerprint([i['source_digest'],i['layout_revision'],i['page_no'],i['bbox_normalized'],i['word_indices']]);files[0].write_text(json.dumps(seal(raw)),encoding='utf8')
    report=run(tmp_path,workspace,dry_run=True)
    assert report['decisions']=={'HOLD':1} and report['decision_reasons']=={'child_atom_not_unique_or_changed':1}


def test_derived_empty_ink_search_is_never_verified_empty(tmp_path):
    workspace,base,_=base_fixture(tmp_path,ink=True)
    report=run(tmp_path,workspace)
    assert report['decisions']=={'UNRESOLVED_RECOVERY':1}
    with bridge.read_db(base.with_name('reanalysis.sqlite')) as db:
        result=bridge.decode(db.execute('SELECT result_json FROM results').fetchone()[0]);d=result['receipt_decisions'][0]
        assert d['child_lineage']['kind']=='DERIVED_NO_TOKEN_SEARCH' and d['reason']=='NO_GLYPH_LIKE_INK_UNVERIFIED' and result['coverage_complete'] is False
