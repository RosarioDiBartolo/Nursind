"""Append-only proof-bound reanalysis of an existing Analyze job; no canonical writes."""
from collections import Counter, defaultdict
from contextlib import closing, nullcontext
import hashlib
import json
from pathlib import Path
import sqlite3
from time import monotonic
from uuid import uuid4
import zlib

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace import analysis_reanalysis as semantic
from core.workspace import analysis_recovery as historical
from core.workspace import analysis_request_recovery as general
from core.workspace.analyze_documents import BLOCKS, block_dir, dump, exact_page, latest, now, pack_payload, read_db, snapshot
from core.workspace.store import Workspace

SCHEMA='nursind.analysis_reanalysis_bridge.v1'
MAX_PAYLOAD=64*1024*1024
DDL='''
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY,base_job_id TEXT NOT NULL,block TEXT NOT NULL,policy_sha TEXT NOT NULL,created TEXT NOT NULL,updated TEXT NOT NULL,status TEXT NOT NULL,summary_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS results(result_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,base_job_id TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,base_output_digest TEXT NOT NULL,policy_sha TEXT NOT NULL,stimulus_digest TEXT NOT NULL,previous_result_id TEXT,previous_output_digest TEXT,observed_revision INTEGER NOT NULL,source_digest TEXT,layout_revision TEXT,page_sha TEXT,predecessor_json TEXT,receipt_witnesses_json BLOB NOT NULL,status TEXT NOT NULL,output_digest TEXT NOT NULL,result_json BLOB NOT NULL,created TEXT NOT NULL,UNIQUE(base_job_id,lot,ref,stimulus_digest),FOREIGN KEY(run_id) REFERENCES runs(run_id));
CREATE INDEX IF NOT EXISTS result_page ON results(base_job_id,lot,ref,created DESC,result_id DESC);
CREATE INDEX IF NOT EXISTS result_status ON results(base_job_id,status,lot,ref);
'''


def need(ok,reason):
    if not ok:raise ValueError(reason)


def policy():
    return fingerprint([SCHEMA,*[file_digest(Path(m.__file__)) for m in (semantic,historical,general)],file_digest(Path(__file__))])


def decode(payload):
    if isinstance(payload,bytes):
        d=zlib.decompressobj();raw=d.decompress(payload,MAX_PAYLOAD+1)
        need(len(raw)<=MAX_PAYLOAD and d.eof and not d.unused_data and not d.unconsumed_tail,'oversized_or_invalid_evidence')
    else:
        need(isinstance(payload,str) and len(payload)<=MAX_PAYLOAD,'invalid_evidence_payload');raw=payload
    return json.loads(raw)


def initialize(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path,timeout=30);db.row_factory=sqlite3.Row;db.execute('PRAGMA foreign_keys=ON')
    existing=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='metadata'").fetchone()
    if existing:
        row=db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone();need(row and row[0]==SCHEMA,'reanalysis_schema_changed')
    db.execute('PRAGMA journal_mode=WAL');db.execute('PRAGMA synchronous=FULL');db.executescript(DDL)
    with db:db.executemany('INSERT OR IGNORE INTO metadata VALUES(?,?)',[('schema',SCHEMA),('evidence_encoding','json-or-zlib-v1')])
    return db


def receipt_files(runs_root,block):
    root=Path(runs_root)
    yield from historical.source_paths(root)
    yield from sorted((general.output_root(root,block)/'regions').glob('*.json'))


def stable_receipt(value):
    # Path spelling is not proof identity; its resolved path is compared
    # separately for an already-stored receipt. Never exclude the file hash.
    return {k:v for k,v in value.items() if k!='receipt_file'}


def verify_file(path,root):
    path=Path(path);need(path.resolve().is_relative_to((Path(root)/'diagnostics').resolve()),'receipt_out_of_diagnostics')
    raw=path.read_bytes();need(len(raw)<=MAX_PAYLOAD,'oversized_receipt')
    sha=hashlib.sha256(raw).hexdigest();value=json.loads(raw)
    reader=general.receipt_view if value.get('schema')==general.SCHEMA else historical.normalized
    normalized=reader(value,path)
    need(normalized['file_sha256']==sha==file_digest(path),'receipt_file_changed_during_verification')
    need(normalized.get('publication')=='none','non_diagnostic_receipt')
    return normalized


def verified_child_receipts(receipts,runs_root):
    """Re-open actual general raw files; never trust a normalized self-claim.

    The current adapter policy must match the receipt's producer before
    regenerating its derived atomic request. A mismatch is an explicit HOLD.
    """
    result={};expected_policy=general.policy()
    for value in receipts:
        if not value.get('trace'):continue
        rid=value['receipt_sha256'];path=Path(value['receipt_file'])
        try:
            need(path.resolve().is_relative_to((Path(runs_root)/'diagnostics').resolve()),'child_path_scope')
            raw=path.read_bytes();need(len(raw)<=MAX_PAYLOAD,'child_raw_size')
            need(hashlib.sha256(raw).hexdigest()==value['file_sha256']==file_digest(path),'child_raw_file_changed')
            receipt=json.loads(raw);need(receipt.get('policy')==expected_policy,'child_raw_policy_changed')
            checked=general.receipt_view(receipt,path)
            need(stable_receipt(checked)==stable_receipt(value),'child_raw_normalized_changed')
            result[rid]=receipt
        except (ValueError,TypeError,KeyError,OSError) as exc:
            # Presence of a rejected proof deliberately prevents falling back
            # to legacy binding or treating the old trace as authoritative.
            result[rid]={'schema':'INVALID_CHILD_RECEIPT','reason':str(exc)}
    return result


def discover(runs_root,block,job_id):
    result=defaultdict(list);counts=Counter();invalid=[];seen={}
    for path in receipt_files(runs_root,block):
        try:receipt=verify_file(path,runs_root)
        except (ValueError,TypeError,KeyError,OSError) as exc:
            counts['INVALID_RECEIPT_FILE']+=1;invalid.append({'file':str(path),'reason':type(exc).__name__});continue
        if not receipt['lot'].startswith(block+'/'):continue
        if receipt.get('trace') and receipt['trace'].get('job_id')!=job_id:
            counts['OTHER_JOB_RECEIPT']+=1;continue
        rid=receipt['receipt_sha256'];key=receipt['lot'],receipt['page_ref'];previous=seen.get(rid)
        if previous is not None:
            if stable_receipt(previous)==stable_receipt(receipt):counts['DUPLICATE_RAW_RECEIPT']+=1;continue
            counts['CONFLICTING_RECEIPT_SHAPE']+=1
        else:seen[rid]=receipt
        result[key].append(receipt);counts['VERIFIED_RAW_RECEIPT']+=1
    return result,counts,invalid


def verified_iteration(db,job_id,lot,ref,iteration):
    it=db.execute('SELECT * FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=?',(job_id,lot,ref,iteration)).fetchone()
    need(it is not None,'missing_prior_iteration')
    evidence=[]
    for row in db.execute('SELECT evidence_id,kind,payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=?',(job_id,lot,ref,iteration)):
        value=decode(row['payload_json']);need(fingerprint([row['kind'],value])==row['evidence_id'],'prior_evidence_tampered')
        evidence.append((row['evidence_id'],row['kind'],value))
    ids=sorted(x[0]for x in evidence);summary=json.loads(it['summary_json']);need(fingerprint({'summary':summary,'evidence_ids':ids})==it['output_digest'],'prior_iteration_tampered')
    return it,summary,evidence,ids


def load_trace(db,row,job,identity):
    lot,ref,jid=row['lot'],row['ref'],row['job_id'];it,summary,evidence,ids=verified_iteration(db,jid,lot,ref,1)
    expected=fingerprint(dict(identity=identity,policy_sha=job['policy_sha'],iteration=1,previous_output_digest=None,receipt_ids=[]))
    need(expected==it['input_digest'],'prior_iteration_input_digest_changed')
    trace={'schema':'nursind.analysis_expectations.v1','coordinate_space':semantic.SPACE,'candidates':[],'gaps':[]};requests=[]
    for _,kind,value in evidence:
        if kind in ('candidates','gaps'):trace[kind].append(value)
        elif kind=='recovery_request':requests.append(value)
        elif kind in semantic.TRACE_FIELDS:
            need(kind not in trace,'duplicate_grouped_prior_evidence');trace[kind]=value
    prior=dict(job_id=jid,lot=lot,ref=ref,iteration=1,output_digest=it['output_digest'],summary=summary,evidence_ids=ids,predecessor=json.loads(row['predecessor_json']),recovery_requests=requests)
    return trace,prior


def stored_recovery_receipts(db,row):
    ids=db.execute("SELECT DISTINCT iteration FROM evidence WHERE job_id=? AND lot=? AND ref=? AND kind='recovery_receipt' ORDER BY iteration",(row['job_id'],row['lot'],row['ref'])).fetchall()
    by_id=defaultdict(list)
    for (iteration,) in ids:
        _,_,items,_=verified_iteration(db,row['job_id'],row['lot'],row['ref'],iteration)
        for _,kind,value in items:
            if kind=='recovery_receipt':by_id[value['receipt_sha256']].append(value)
    return by_id


def bind_witnesses(receipts,stored):
    trust={};witnesses=[];errors=[];valid=[]
    for receipt in receipts:
        rid=receipt['receipt_sha256'];prior=stored.get(rid,[])
        if any(stable_receipt(v)!=stable_receipt(receipt) for v in prior):
            errors.append({'receipt_sha256':rid,'reason':'stored_receipt_payload_changed'});continue
        # A raw copy may have moved or been duplicated. The immutable file SHA
        # and all normalized content, not a path string, bind the witness.
        norm=fingerprint(receipt)
        if rid in trust and trust[rid]!=norm:
            errors.append({'receipt_sha256':rid,'reason':'conflicting_normalized_receipt'});trust.pop(rid,None);valid=[r for r in valid if r['receipt_sha256']!=rid];continue
        trust[rid]=norm;valid.append(receipt)
        witnesses.append(dict(receipt_sha256=rid,file_sha256=receipt['file_sha256'],file=receipt['receipt_file'],normalized_sha256=norm,matched_stored_receipt=bool(prior),source_digest=receipt['source_digest'],layout_revision=receipt['layout_revision'],page_sha=receipt['page_sha']))
    bad={x['receipt_sha256'] for x in errors};trust={k:v for k,v in trust.items() if k not in bad};valid=[r for r in valid if r['receipt_sha256']not in bad]
    return valid,trust,witnesses,errors


def previous_result(db,jid,lot,ref,base_output,policy_sha):
    if db is None:return None,None
    row=db.execute('''SELECT * FROM results WHERE base_job_id=? AND lot=? AND ref=? AND base_output_digest=? AND policy_sha=?
      ORDER BY created DESC,result_id DESC LIMIT 1''',(jid,lot,ref,base_output,policy_sha)).fetchone()
    if not row:return None,None
    value=decode(row['result_json']);need(fingerprint({k:v for k,v in value.items() if k!='output_digest'})==value.get('output_digest')==row['output_digest'],'stored_reanalysis_output_tampered')
    return row,value


def hold_result(reason):
    value=dict(schema=semantic.SCHEMA,status='HOLD',publication='none',canonical_changes=0,coverage_complete=False,receipt_decisions=[],searches=[],derived_hypotheses=[],gap_transitions=[],gap_transition_rollup=[],candidate_changes=[],stop_reasons=[reason])
    value['output_digest']=fingerprint(value);return value


def replay_page(workspace,analysis_db,ledger,job,lot,ref,receipts,policy_sha,manifest_cache,runs_root):
    with snapshot(analysis_db) as base_db:
        row=base_db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(job['job_id'],lot,ref)).fetchone()
        if not row or not row['iteration_count']:return {'disposition':'DEFER_UNANALYZED_PAGE'}
        first=base_db.execute('SELECT output_digest FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job['job_id'],lot,ref)).fetchone()
        if first is None:return {'disposition':'DEFER_UNANALYZED_PAGE'}
        stored=stored_recovery_receipts(base_db,row)
        valid,trust,witnesses,errors=bind_witnesses(receipts,stored)
        previous,prior_result=previous_result(ledger,job['job_id'],lot,ref,first[0],policy_sha)
        # Preserve evidence history if a formerly-read receipt has disappeared.
        old_witnesses=decode(previous['receipt_witnesses_json']) if previous else []
        missing_receipts=sorted({w['receipt_sha256'] for w in old_witnesses}-set(trust))
        with snapshot(workspace) as live:
            revision=Workspace._revision(live)
            try:
                _,current,_,identity=exact_page(live,row,manifest_cache)
                trace,prior=load_trace(base_db,row,job,identity)
                result=None
            except (ValueError,KeyError,TypeError) as exc:
                identity={k:row[k] for k in ('source_digest','layout_revision','page_sha')};identity['predecessor']=json.loads(row['predecessor_json']) if row['predecessor_json'] else None
                result=hold_result(str(exc));trace=None;prior=None
            stimulus=fingerprint(dict(base_output_digest=first[0],identity=identity,receipts=sorted((r['receipt_sha256'],r['file_sha256'],fingerprint(stable_receipt(r)))for r in receipts),errors=errors,missing_receipts=missing_receipts,policy=policy_sha,hold_reason=(result or {}).get('stop_reasons')))
            if ledger and ledger.execute('SELECT 1 FROM results WHERE base_job_id=? AND lot=? AND ref=? AND stimulus_digest=?',(job['job_id'],lot,ref,stimulus)).fetchone():return {'disposition':'ALREADY_REANALYZED'}
            if result is None:
                if errors or missing_receipts:
                    result=hold_result('receipt_evidence_missing_or_conflicting')
                    result.update(receipt_verification_holds=errors,missing_prior_receipts=missing_receipts)
                    result['output_digest']=fingerprint({k:v for k,v in result.items() if k!='output_digest'})
                else:
                    use_prior=prior_result if prior_result and prior_result.get('identity') and prior_result.get('status')=='REANALYZED_EVIDENCE_ONLY' else None
                    result=semantic.reanalyze_iteration(trace,valid,current_page=current,current_identity=identity,prior_iteration=prior,verified_receipt_digests=trust,previous_reanalysis=use_prior,previous_reanalysis_sha256=previous['output_digest'] if use_prior else None,verified_child_receipts=verified_child_receipts(valid,runs_root))
    need(result.get('publication')=='none' and result.get('canonical_changes')==0 and result.get('coverage_complete')is False,'invalid_reanalysis_contract')
    need(fingerprint({k:v for k,v in result.items() if k!='output_digest'})==result['output_digest'],'invalid_reanalysis_output_digest')
    return dict(disposition='RESULT',identity=identity,result=result,base_output_digest=first[0],stimulus_digest=stimulus,observed_revision=revision,previous_result_id=previous['result_id'] if previous else None,previous_output_digest=previous['output_digest'] if previous else None,receipt_witnesses=witnesses)


def execute(workspace,runs_root,block,*,job_id=None,max_pages=1000,max_seconds=180,dry_run=False,progress_fn=None,out=None):
    need(block in BLOCKS and 1<=max_pages<=10000 and 0<max_seconds<=3600,'invalid_reanalysis_budget')
    analysis_db=block_dir(runs_root,block)/'analysis.sqlite';home=Path(out) if out else block_dir(runs_root,block)
    need(home.resolve().is_relative_to((Path(runs_root)/'diagnostics').resolve()),'reanalysis_output_out_of_diagnostics')
    need(analysis_db.is_file(),'analysis_sidecar_missing');target=home/'reanalysis.sqlite'
    with snapshot(analysis_db) as db:
        found=db.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,block)).fetchone() if job_id else latest(db,block)
        need(found is not None,'analysis_job_missing');job=dict(found)
    with snapshot(workspace) as live:revision=Workspace._revision(live)
    receipts,discovery,invalid=discover(runs_root,block,job['job_id']);pd=policy();started=monotonic();run_id=uuid4().hex;counts=Counter();decisions=Counter();transitions=Counter();samples=[];manifest_cache={};decision_reasons=Counter()
    context=nullcontext() if dry_run else run_lease(home/'reanalysis.lock')
    with context,closing(read_db(target) if dry_run and target.exists() else initialize(target) if not dry_run else sqlite3.connect(':memory:')) as ledger:
        if dry_run and not target.exists():ledger=None
        if not dry_run:
            with ledger:ledger.execute('INSERT INTO runs VALUES(?,?,?,?,?,?,?,?)',(run_id,job['job_id'],block,pd,now(),now(),'RUNNING','{}'))
        def finish(status):
            summary=dict(schema=SCHEMA,run_id=run_id,base_job_id=job['job_id'],block=block,snapshot_revision=revision,policy_sha=pd,status=status,receipt_pages=len(receipts),discovery=dict(discovery),invalid_receipts=invalid,counts=dict(counts),decisions=dict(decisions),decision_reasons=dict(decision_reasons),gap_transitions=dict(transitions),samples=samples,seconds=round(monotonic()-started,3),publication='none',canonical_changes=0,coverage_complete=False,dry_run=dry_run)
            if not dry_run:
                with ledger:ledger.execute('UPDATE runs SET status=?,updated=?,summary_json=? WHERE run_id=?',(status,now(),dump(summary),run_id))
            if progress_fn:progress_fn(summary)
            return summary
        processed=0;status='COMPLETE'
        try:
            for (lot,ref),items in sorted(receipts.items()):
                if processed>=max_pages or monotonic()-started>=max_seconds:status='PAUSED_BUDGET';break
                try:record=replay_page(workspace,analysis_db,ledger,job,lot,ref,items,pd,manifest_cache,runs_root)
                except (ValueError,KeyError,TypeError,sqlite3.Error) as exc:
                    counts['HOLD_INVALID_PRIOR_EVIDENCE']+=1
                    if len(samples)<20:samples.append(dict(lot=lot,ref=ref,status='HOLD_INVALID_PRIOR_EVIDENCE',reason=type(exc).__name__))
                    continue
                counts[record['disposition']]+=1
                if record['disposition']!='RESULT':continue
                processed+=1
                value=record['result'];identity=record['identity'];counts[value['status']]+=1
                decisions.update(d['status']for d in value['receipt_decisions']);decision_reasons.update(str(d.get('reason')or 'unspecified')for d in value['receipt_decisions']);transitions.update(d['proposed_transition']for d in value.get('gap_transition_rollup',[]))
                if len(samples)<20:samples.append(dict(lot=lot,ref=ref,status=value['status'],output_digest=value['output_digest'],stop_reasons=value['stop_reasons'],decision_counts=dict(Counter(d['status']for d in value['receipt_decisions']))))
                if not dry_run:
                    result_id=fingerprint([job['job_id'],lot,ref,record['stimulus_digest']])
                    with ledger:ledger.execute('INSERT INTO results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(result_id,run_id,job['job_id'],lot,ref,record['base_output_digest'],pd,record['stimulus_digest'],record['previous_result_id'],record['previous_output_digest'],record['observed_revision'],identity.get('source_digest'),identity.get('layout_revision'),identity.get('page_sha'),dump(identity.get('predecessor')),pack_payload(record['receipt_witnesses']),value['status'],value['output_digest'],pack_payload(value),now()))
            return finish(status)
        except KeyboardInterrupt:return finish('PAUSED_BUDGET')
        except BaseException:
            finish('ERROR');raise
