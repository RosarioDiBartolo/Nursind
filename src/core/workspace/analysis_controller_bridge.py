"""Explicit, proposal-only controller over an immutable Analyze job."""
from collections import Counter
from contextlib import closing, nullcontext
import json
from pathlib import Path
import sqlite3
from time import monotonic

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace import analysis_iteration_controller as controller
from core.workspace import analysis_reanalysis_bridge as reanalysis
from core.workspace.analyze_documents import BLOCKS, block_dir, exact_page, latest, now, pack_payload, read_db, snapshot
from core.workspace.store import Workspace

SCHEMA='nursind.analysis_controller_bridge.v1'
ATTESTATIONS='nursind.analysis_attestation_bundle.v1'
DDL='''CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS states(state_id TEXT PRIMARY KEY,base_job_id TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,policy_sha TEXT NOT NULL,stimulus_sha TEXT NOT NULL,base_output_digest TEXT NOT NULL,initial_state_sha TEXT NOT NULL,state_sha256 TEXT NOT NULL,observed_revision INTEGER NOT NULL,status TEXT NOT NULL,stop_reason TEXT,state_json BLOB NOT NULL,witness_json BLOB NOT NULL,created TEXT NOT NULL,UNIQUE(base_job_id,lot,ref,stimulus_sha));
CREATE INDEX IF NOT EXISTS states_page ON states(base_job_id,lot,ref,created DESC,state_id);'''


def need(ok,reason):
    if not ok:raise ValueError(reason)


def load_attestations(path,sha,root):
    if path is None and sha is None:return {},None
    need(path is not None and sha is not None,'attestation_bundle_requires_external_sha256')
    path=Path(path).resolve();scope=(Path(root)/'diagnostics').resolve()
    need(path.is_relative_to(scope) and path.stat().st_size<=reanalysis.MAX_PAYLOAD,'attestation_bundle_scope_or_size')
    raw=path.read_bytes()
    import hashlib
    need(hashlib.sha256(raw).hexdigest()==sha==file_digest(path),'attestation_bundle_file_digest')
    bundle=json.loads(raw);need(bundle.get('schema')==ATTESTATIONS and isinstance(bundle.get('entries'),list),'attestation_bundle_schema')
    need(len(bundle['entries'])<=10000,'attestation_bundle_budget')
    result={}
    for entry in bundle['entries']:
        proof=entry['attestation'];pin=entry['attestation_sha256'];crop=(scope/entry['crop_file']).resolve()
        need(pin==fingerprint(proof) and pin not in result and proof.get('review_kind')=='INDEPENDENT_VISUAL','attestation_entry_seal')
        need(crop.is_relative_to(scope) and crop.is_file() and file_digest(crop)==proof.get('crop_image_sha256'),'attestation_crop_file_seal')
        result[pin]=proof
    return result,sha


def initialize(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path,timeout=30);db.row_factory=sqlite3.Row
    existing=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='metadata'").fetchone()
    if existing:
        row=db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone();need(row and row[0]==SCHEMA,'controller_bridge_schema_changed')
    db.execute('PRAGMA journal_mode=WAL');db.execute('PRAGMA synchronous=FULL');db.executescript(DDL)
    with db:db.execute('INSERT OR IGNORE INTO metadata VALUES(?,?)',('schema',SCHEMA))
    return db


def execute(workspace,runs_root,block,*,job_id=None,max_pages=100,max_seconds=180,max_passes=3,max_receipts=30,max_regions=20,attestations_path=None,attestations_sha=None,dry_run=False):
    need(block in BLOCKS and 1<=max_pages<=1000 and 0<max_seconds<=3600,'controller_bridge_budget')
    need(1<=max_passes<=10 and 1<=max_receipts<=200 and 1<=max_regions<=200,'controller_page_budget')
    home=block_dir(runs_root,block);base_path=home/'analysis.sqlite';target=home/'controller.sqlite'
    trusted,bundle_pin=load_attestations(attestations_path,attestations_sha,runs_root)
    with snapshot(base_path) as db:
        found=db.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,block)).fetchone() if job_id else latest(db,block)
        need(found is not None,'analysis_job_missing');job=dict(found)
    grouped,discovery,invalid=reanalysis.discover(runs_root,block,job['job_id'])
    policy=fingerprint([SCHEMA,file_digest(Path(__file__)),file_digest(Path(controller.__file__)),reanalysis.policy()])
    counts=Counter();decisions=Counter();samples=[];started=monotonic();processed=0;status='COMPLETE';cache={}
    budget=dict(max_passes=max_passes,max_receipts=max_receipts,max_regions=max_regions)
    context=nullcontext() if dry_run else run_lease(home/'controller.lock')
    with context,closing(read_db(target) if dry_run and target.exists() else sqlite3.connect(':memory:') if dry_run else initialize(target)) as ledger:
        if dry_run and not target.exists():ledger.executescript(DDL)
        for (lot,ref),receipts in sorted(grouped.items()):
            if processed>=max_pages or monotonic()-started>=max_seconds:status='PAUSED_BUDGET';break
            try:
                with snapshot(base_path) as base,snapshot(workspace) as live:
                    row=base.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(job['job_id'],lot,ref)).fetchone()
                    if not row or not row['iteration_count']:counts['DEFER_UNANALYZED_PAGE']+=1;continue
                    parsed,effective,_,identity=exact_page(live,row,cache)
                    trace,prior=reanalysis.load_trace(base,row,job,identity)
                    stored=reanalysis.stored_recovery_receipts(base,row)
                    valid,trust,witnesses,errors=reanalysis.bind_witnesses(receipts,stored)
                    need(not errors,'receipt_binding_conflict')
                    pins={k:v for k,v in trusted.items() if v.get('receipt_sha256') in trust}
                    stimulus=fingerprint([policy,prior['output_digest'],identity,budget,sorted(trust.items()),bundle_pin,sorted(pins)])
                    existing=ledger.execute('SELECT state_sha256,state_json FROM states WHERE base_job_id=? AND lot=? AND ref=? AND stimulus_sha=?',(job['job_id'],lot,ref,stimulus)).fetchone()
                    if existing:
                        controller._state_ok(reanalysis.decode(existing[1]),existing[0]);counts['ALREADY_RECORDED']+=1;continue
                    initial=controller.start_controller(parsed,effective,trace,prior,identity,**budget)
                    state=controller.advance_controller(initial,expected_state_sha256=initial['state_sha256'],parsed_page=parsed,effective_page=effective,current_identity=identity,recovery_receipts=valid,verified_receipt_digests=trust,trusted_attestations=pins)
                    controller._state_ok(state,state['state_sha256'])
                    need(state['publication']=='none' and state['canonical_changes']==0 and state['coverage_complete'] is False,'controller_output_contract')
                    revision=Workspace._revision(live)
                processed+=1;counts[state['stop_reason'] or state['status']]+=1
                decisions.update(d['status'] for h in state['history'] for d in h['receipt_decisions'])
                if len(samples)<20:samples.append(dict(lot=lot,ref=ref,status=state['status'],stop_reason=state['stop_reason'],state_sha256=state['state_sha256'],next_requests=len(state['next_requests'])))
                if not dry_run:
                    state_id=fingerprint([job['job_id'],lot,ref,stimulus])
                    with ledger:ledger.execute('INSERT INTO states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(state_id,job['job_id'],lot,ref,policy,stimulus,prior['output_digest'],initial['state_sha256'],state['state_sha256'],revision,state['status'],state['stop_reason'],pack_payload(state),pack_payload(dict(receipts=witnesses,attestation_bundle_sha256=bundle_pin,attestations=pins)),now()))
            except (ValueError,TypeError,KeyError,sqlite3.Error) as exc:
                counts['HOLD_INVALID_PREDECESSOR_OR_EVIDENCE']+=1
                if len(samples)<20:samples.append(dict(lot=lot,ref=ref,status='HOLD_INVALID_PREDECESSOR_OR_EVIDENCE',reason=str(exc)))
    return dict(schema=SCHEMA,base_job_id=job['job_id'],policy_sha=policy,block=block,status=status,processed=processed,receipt_pages=len(grouped),counts=dict(counts),decisions=dict(decisions),discovery=dict(discovery),invalid_receipts=len(invalid),samples=samples,attestation_bundle_sha256=bundle_pin,publication='none',canonical_changes=0,coverage_complete=False,seconds=round(monotonic()-started,3),dry_run=dry_run)
