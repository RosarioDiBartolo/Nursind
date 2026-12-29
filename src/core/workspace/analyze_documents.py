"""Checkpointed, evidence-only analysis on frozen Parsed/Effective. Never publishes or invokes paid OCR."""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import inspect
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4
import zlib

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.store import Workspace

SCHEMA = 'nursind.analyze_documents.v1'
BLOCKS = {'Blocco 1': 'blocco-1', 'Blocco 2-input': 'blocco-2-input'}
FINAL = ('COMPLETE_ANALYSIS', 'HOLD', 'STALE', 'ERROR')
DEFAULT_MAX_ITERATIONS = 3
DDL = '''
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS jobs(job_id TEXT PRIMARY KEY,block TEXT NOT NULL,snapshot_revision INTEGER NOT NULL,policy_sha TEXT NOT NULL,status TEXT NOT NULL,created TEXT NOT NULL,updated TEXT NOT NULL,summary_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pages(job_id TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,doc TEXT NOT NULL,status TEXT NOT NULL,source_digest TEXT,layout_revision TEXT,page_sha TEXT,predecessor_json TEXT,iteration_count INTEGER NOT NULL DEFAULT 0,stop_reason TEXT,summary_json TEXT,composition_key TEXT,projection_key TEXT,manifest_sha TEXT,observed_revision INTEGER,priority INTEGER NOT NULL DEFAULT 4,PRIMARY KEY(job_id,lot,ref),FOREIGN KEY(job_id) REFERENCES jobs(job_id));
CREATE TABLE IF NOT EXISTS iterations(job_id TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,iteration INTEGER NOT NULL,input_digest TEXT NOT NULL,output_digest TEXT NOT NULL,summary_json TEXT NOT NULL,PRIMARY KEY(job_id,lot,ref,iteration),FOREIGN KEY(job_id,lot,ref) REFERENCES pages(job_id,lot,ref));
CREATE TABLE IF NOT EXISTS evidence(job_id TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,iteration INTEGER NOT NULL,evidence_id TEXT NOT NULL,kind TEXT NOT NULL,payload_json TEXT NOT NULL,PRIMARY KEY(job_id,lot,ref,iteration,evidence_id),FOREIGN KEY(job_id,lot,ref,iteration) REFERENCES iterations(job_id,lot,ref,iteration));
CREATE INDEX IF NOT EXISTS pages_status ON pages(job_id,status,lot,ref);
CREATE INDEX IF NOT EXISTS evidence_kind ON evidence(job_id,lot,ref,iteration,kind);
CREATE INDEX IF NOT EXISTS jobs_latest ON jobs(created DESC,job_id DESC);
'''


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def pack_payload(payload):
    text=dump(payload)
    if len(text)<8192:return text
    return zlib.compress(text.encode('utf-8'),level=3)


def unpack_payload(value):
    return json.loads(zlib.decompress(value) if isinstance(value,bytes) else value)


def read_db(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    return db


@contextmanager
def snapshot(path):
    with closing(read_db(path)) as db:
        db.execute('BEGIN')
        yield db


def initialize(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA foreign_keys=ON')
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.executescript(DDL)
    with db:
        schema = db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone()
        if schema and schema[0] != SCHEMA:
            raise ValueError('unsupported_analysis_schema')
        db.execute("INSERT OR IGNORE INTO metadata VALUES('schema',?)", (SCHEMA,))
        db.execute("INSERT OR IGNORE INTO metadata VALUES('evidence_encoding','json-or-zlib-v1')")
    if 'priority' not in {r[1] for r in db.execute('PRAGMA table_info(pages)')}:
        with db:db.execute('ALTER TABLE pages ADD COLUMN priority INTEGER NOT NULL DEFAULT 4')
    with db:db.execute('CREATE INDEX IF NOT EXISTS pages_priority ON pages(job_id,status,priority,lot,ref)')
    return db


def block_dir(runs_root, block):
    if block not in BLOCKS:
        raise ValueError('unknown_analysis_block')
    return Path(runs_root) / 'diagnostics' / 'analyze-documents' / BLOCKS[block]


def policy_identity(evaluator, receipt_adapter=None):
    path = inspect.getsourcefile(evaluator)
    if not path:
        raise ValueError('unknown_analysis_evaluator')
    from core.workspace import recovery_plan, missing_row_detection, geometry_recovery
    from core.workspace import analysis_grid_residuals, analysis_region_links
    dependencies = [file_digest(Path(module.__file__)) for module in (
        recovery_plan, missing_row_detection, geometry_recovery, analysis_grid_residuals, analysis_region_links)]
    adapter=inspect.getsourcefile(receipt_adapter) if receipt_adapter else None
    return fingerprint([SCHEMA, file_digest(Path(__file__)), file_digest(Path(path)),dependencies,file_digest(Path(adapter)) if adapter else None])


def load_census(path, sha):
    if path is None:
        return None
    if not sha or file_digest(path) != sha:
        raise ValueError('census_seal_mismatch')
    db = read_db(path)
    try:
        identity = json.loads(db.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
        if identity['schema'] != 'nursind.expected_punch.full_frozen_census.v1':
            raise ValueError('census_schema_mismatch')
        if db.execute('SELECT COUNT(*) FROM page_results').fetchone()[0] != identity['total']:
            raise ValueError('incomplete_census')
    except BaseException:
        db.close()
        raise
    from core.tools import expected_punch_shadow, expected_punch_region, expected_punch_effective_filter, expected_punch_visual_receipts
    from core.workspace.expected_punch_gaps import producer
    modules=(expected_punch_shadow,expected_punch_region,expected_punch_effective_filter,expected_punch_visual_receipts)
    identity['_detector_compatible']=all(identity['producer'].get(m.__name__)==file_digest(Path(m.__file__)) for m in modules)
    identity['_current_producer']=producer()
    return db, identity


def start_job(db, workspace, block, policy_sha, census_sha=None,census=None):
    job_id = uuid4().hex
    with snapshot(workspace) as live:
        revision = Workspace._revision(live)
        lots = live.execute('SELECT id,manifest FROM lots WHERE id LIKE ? ORDER BY id', (block + '/%',)).fetchall()
        if not lots:
            raise ValueError('block_has_no_lots')
        manifests = {r['id']: fingerprint(json.loads(r['manifest'])) for r in lots}
        has_explorer=live.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='explorer_projection'").fetchone()
        if has_explorer:
            inventory=live.execute("""SELECT p.lot,p.ref,p.doc,d.composition_key,d.projection_key,
                e.open_gaps,CASE WHEN json_valid(e.payload) THEN json_extract(e.payload,'$.delivery_gap') END delivery_gap,
                CASE WHEN json_valid(e.payload) THEN json_extract(e.payload,'$.state') END page_state
                FROM pages p LEFT JOIN document_projection d ON p.lot=d.lot AND p.doc=d.doc
                LEFT JOIN explorer_projection e ON p.lot=e.lot AND p.ref=e.ref AND e.stage='effective'
                WHERE p.lot LIKE ? ORDER BY p.lot,p.ref""",(block+'/%',))
        else:
            inventory=live.execute("""SELECT p.lot,p.ref,p.doc,d.composition_key,d.projection_key,0 open_gaps,0 delivery_gap,NULL page_state
                FROM pages p LEFT JOIN document_projection d ON p.lot=d.lot AND p.doc=d.doc
                WHERE p.lot LIKE ? ORDER BY p.lot,p.ref""",(block+'/%',))
        candidate_pages={(r[0],r[1]) for r in census[0].execute('SELECT lot,ref FROM page_results WHERE lot LIKE ? AND candidate_count>0',(block+'/%',))} if census else set()
        def priority(r):
            candidate=(r['lot'],r['ref']) in candidate_pages
            if candidate and r['delivery_gap']:return 0
            if candidate:return 1
            if r['delivery_gap'] or r['open_gaps']:return 2
            if r['page_state']=='READY':return 3
            return 4
        with db:
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)', (job_id, block, revision, policy_sha, 'RUNNING', now(), now(), dump({'census_sha256': census_sha})))
            db.executemany('''INSERT INTO pages(job_id,lot,ref,doc,status,composition_key,projection_key,manifest_sha,priority)
                VALUES(?,?,?,?,?,?,?,?,?)''', ((job_id,r['lot'],r['ref'],r['doc'],'PENDING',r['composition_key'],r['projection_key'],manifests[r['lot']],priority(r)) for r in inventory))
            count = db.execute('SELECT COUNT(*) FROM pages WHERE job_id=?',(job_id,)).fetchone()[0]
            if not count:
                raise ValueError('block_has_no_pages')
    return db.execute('SELECT * FROM jobs WHERE job_id=?',(job_id,)).fetchone()


def latest(db, block):
    return db.execute('SELECT * FROM jobs WHERE block=? ORDER BY created DESC,job_id DESC LIMIT 1',(block,)).fetchone()


def exact_page(live, row, manifest_cache):
    current = live.execute('''SELECT d.composition_key,d.projection_key,p.doc
        FROM pages p LEFT JOIN document_projection d ON d.lot=p.lot AND d.doc=p.doc
        WHERE p.lot=? AND p.ref=?''',(row['lot'],row['ref'])).fetchone()
    if not current or current['doc'] != row['doc']:
        raise ValueError('page_inventory_changed')
    if not current['composition_key'] or not current['projection_key']:
        raise ValueError('projection_not_available')
    manifest_key=(Workspace._revision(live),row['lot'])
    if manifest_key not in manifest_cache:
        manifest=live.execute('SELECT manifest FROM lots WHERE id=?',(row['lot'],)).fetchone()
        if not manifest:raise ValueError('lot_manifest_missing')
        manifest_cache[manifest_key]=fingerprint(json.loads(manifest[0]))
    manifest_sha=manifest_cache[manifest_key]
    if (current['composition_key'] != row['composition_key'] or current['projection_key'] != row['projection_key']
            or manifest_sha != row['manifest_sha']):
        raise ValueError('frozen_document_or_manifest_changed')
    lot,ref = row['lot'],row['ref']
    ws = Workspace.__new__(Workspace)
    parsed = ws._parsed_page(live,lot,ref)
    detail = live.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    if not detail:
        raise ValueError('effective_projection_missing')
    effective = json.loads(zlib.decompress(detail[0]))['page']
    if effective.get('page_ref') != ref:
        raise ValueError('effective_reference_mismatch')
    ctx = effective.get('integration_context') or {}
    src = ctx.get('page') or {}
    layout = ctx.get('spatial_context') or {}
    geom = effective.get('geometry') or {}
    sources=[list(r) for r in live.execute('SELECT rowid,* FROM sources WHERE lot=? AND ref=? ORDER BY rowid',(lot,ref))]
    ready=[list(r) for r in live.execute('SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id',(lot,ref))]
    pred=dict(document=row['doc'],parsed_sha256=fingerprint(parsed),sources_sha256=fingerprint(sources),ready_sha256=fingerprint(ready),lot_manifest_sha256=manifest_sha)
    identity = {'source_digest':src.get('source_digest'),'layout_revision':geom.get('layout_revision'), 'page_sha':fingerprint(effective), 'predecessor':pred}
    if parsed.get('geometry',{}).get('layout_revision') != identity['layout_revision'] or (parsed.get('integration_context',{}).get('page') or {}).get('source_digest') != identity['source_digest']:
        raise ValueError('parsed_effective_source_layout_mismatch')
    if identity['layout_revision'] and fingerprint(layout) != identity['layout_revision']:
        raise ValueError('frozen_layout_mismatch')
    if src.get('source_mismatch'):
        raise ValueError('source_mismatch')
    if row['page_sha'] and (row['page_sha'] != identity['page_sha'] or json.loads(row['predecessor_json']) != identity['predecessor']):
        raise ValueError('page_predecessor_changed')
    return parsed,effective,layout,identity


def exact_cache(census, lot, ref, identity, parsed, effective):
    if not census:
        return None
    db, meta = census
    r = db.execute('SELECT source_digest,layout_revision,page_sha,status,record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    if not r or (r['source_digest'],r['layout_revision'],r['page_sha']) != tuple(identity[k] for k in ('source_digest','layout_revision','page_sha')):
        return None
    if not all(identity[k] for k in ('source_digest','layout_revision','page_sha')):
        return None
    value = json.loads(r['record'])
    candidates=value.get('candidates',[])
    witness={'status':r['status'],'candidates':candidates,'source_revision':meta['revision'],'record_sha256':fingerprint(value),'historical_producer':meta['producer'],'candidate_reuse_verified':False}
    if meta.get('_detector_compatible') and r['status'] in ('SHADOW_CANDIDATES','SHADOW_NO_CANDIDATE') and fingerprint(parsed.get('diagnostics'))==fingerprint(effective.get('diagnostics')):
        witness.update(candidate_reuse_verified=True,candidate_meta=dict(status='SHADOW',complete_candidates=True,producer=meta['_current_producer'],source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],effective_page_sha256=identity['page_sha'],parsed_sha256=identity['predecessor']['parsed_sha256'],candidate_count=len(candidates),candidate_sha256=fingerprint(candidates)))
    return witness


def receipt_index(adapter, block, runs_root, revision):
    index = defaultdict(list)
    if adapter is None:
        return index
    for item in adapter(block=block,runs_root=Path(runs_root),revision=revision):
        ref = item.get('page_ref') or item.get('ref')
        lot = item.get('lot')
        if isinstance(lot,str) and lot.startswith(block+'/') and isinstance(ref,str):
            index[lot,ref].append(item)
    return index


def receipt_binding(receipts, identity):
    exact,held = [],[]
    for r in receipts:
        current = r.get('identity') or r
        seal = r.get('receipt_sha256')
        if not isinstance(seal,str) or len(seal)!=64 or any(c not in '0123456789abcdef' for c in seal):
            held.append({'reason':'receipt_seal_missing','region':r.get('region')})
            continue
        if all(current.get(k)==identity[k] for k in ('source_digest','layout_revision','page_sha','predecessor')):
            exact.append(r)
        else:
            held.append({'receipt_sha256':seal,'reason':'receipt_predecessor_or_page_changed','region':r.get('region')})
    # One physical receipt may be present in several historical runs. Keep one stable record.
    return list({r['receipt_sha256']:r for r in exact}.values()),held


def evaluate(evaluator, parsed, effective, layout, cache):
    args = {'layout': layout}
    parameters = inspect.signature(evaluator).parameters
    if cache and cache.get('candidate_reuse_verified') and 'frozen_candidates' in parameters:
        args['frozen_candidates'] = cache['candidates']
    if cache and cache.get('candidate_reuse_verified') and 'frozen_census_status' in parameters:
        args['frozen_census_status'] = cache['candidate_meta']
    result = evaluator(parsed,effective,**args)
    if not isinstance(result,dict):
        raise ValueError('invalid_expectation_result')
    return result


def items_from(result, cache):
    items = []
    for field in ('identity','geometry','confidence','hypotheses','searches','observed_tokens','stop_reasons',
                  'grid_status','unlocated_events','unassigned_word_indices','inventory_schema'):
        value = result.get(field)
        if value is not None:
            items.append((field,value))
    for field in ('candidates','gaps'):
        value = result.get(field) or []
        if isinstance(value,dict):
            items.append((field,value))
        else:
            items.extend((field,item) for item in value)
    if cache:
        items.append(('frozen_census_reuse',{k:v for k,v in cache.items() if k!='candidates'}))
    return items


def recovery_requests(result, identity):
    """Coalesce equal physical regions, retaining distinct proof obligations and reasons."""
    regions={}
    for search in result.get('searches') or []:
        if not isinstance(search,dict):continue
        bbox=search.get('recovery_bbox')
        if not isinstance(bbox,(list,tuple)) or len(bbox)!=4 or not all(isinstance(v,(int,float)) and 0<=v<=1 for v in bbox):continue
        if not (bbox[0]<bbox[2] and bbox[1]<bbox[3]):continue
        candidates=search.get('candidate_ids') or []
        gaps=search.get('gap_ids') or []
        strategies=search.get('proposed_strategies') or []
        if not (candidates or gaps) or not strategies:continue
        words=sorted(set(search.get('word_indices') or []))
        key=fingerprint([identity['source_digest'],identity['layout_revision'],list(bbox),words])
        row=regions.setdefault(key,dict(request_id=key,source_digest=identity['source_digest'],layout_revision=identity['layout_revision'],bbox=list(bbox),word_indices=words,search_ids=[],candidate_ids=[],gap_ids=[],reason_codes=[],proposed_strategies=[],state='PROPOSAL_ONLY'))
        for field,value in (('search_ids',[search.get('search_id')]),('candidate_ids',candidates),('gap_ids',gaps),('reason_codes',[search.get('reason')]),('proposed_strategies',strategies)):
            for item in value:
                if item is not None and item not in row[field]:row[field].append(item)
    return list(regions.values())

def stored_receipts(db, row):
    values = db.execute("SELECT payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND kind IN ('recovery_receipt','held_receipt')",(row['job_id'],row['lot'],row['ref']))
    return {unpack_payload(v[0]).get('receipt_sha256') for v in values if unpack_payload(v[0]).get('receipt_sha256')}


def write_iteration(db,row,identity,policy_sha,iteration,summary,items,receipt_ids=()):
    previous = db.execute('SELECT output_digest FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=?',(row['job_id'],row['lot'],row['ref'],iteration-1)).fetchone()
    inp = fingerprint(dict(identity=identity,policy_sha=policy_sha,iteration=iteration,previous_output_digest=previous[0] if previous else None,receipt_ids=sorted(receipt_ids)))
    uniq = {fingerprint([kind,payload]):(kind,pack_payload(payload)) for kind,payload in items}
    out = fingerprint(dict(summary=summary,evidence_ids=sorted(uniq)))
    key = (row['job_id'],row['lot'],row['ref'],iteration)
    db.execute('INSERT INTO iterations VALUES(?,?,?,?,?,?,?)',(*key,inp,out,dump(summary)))
    db.executemany('INSERT INTO evidence VALUES(?,?,?,?,?,?,?)',((*key,eid,kind,value)for eid,(kind,value) in uniq.items()))
    return out


def checkpoint(db,row,identity,iteration,status,reason,summary,revision):
    db.execute('''UPDATE pages SET status=?,source_digest=?,layout_revision=?,page_sha=?,predecessor_json=?,iteration_count=?,stop_reason=?,summary_json=?,observed_revision=? WHERE job_id=? AND lot=? AND ref=?''',
        (status,identity.get('source_digest'),identity.get('layout_revision'),identity.get('page_sha'),dump(identity.get('predecessor')) if identity.get('predecessor') else None,iteration,reason,dump(summary),revision,row['job_id'],row['lot'],row['ref']))


def analyze_page(db,live,row,job,evaluator,census,receipts,max_iterations,manifest_cache):
    revision = Workspace._revision(live)
    try:
        parsed,effective,layout,identity = exact_page(live,row,manifest_cache)
    except (ValueError, KeyError) as exc:
        reason = str(exc)
        status = 'STALE' if 'changed' in reason else 'HOLD'
        identity = {k:row[k] for k in ('source_digest','layout_revision','page_sha')}
        identity['predecessor'] = json.loads(row['predecessor_json']) if row['predecessor_json'] else None
        with db:
            checkpoint(db,row,identity,row['iteration_count'],status,reason,{'coverage_complete':False,'analysis_status':status},revision)
        return status
    exact,held = receipt_binding(receipts,identity)
    iteration = row['iteration_count']
    # All rows and their evidence are committed atomically. No partial checkpoint.
    with db:
        if iteration==0:
            cache=exact_cache(census,row['lot'],row['ref'],identity,parsed,effective)
            result=evaluate(evaluator,parsed,effective,layout,cache)
            searches = result.get('searches') or []
            search_counts = Counter(s.get('status','unknown') for s in searches if isinstance(s,dict))
            candidates = result.get('candidates') or []
            gaps = result.get('gaps') or []
            summary={'phase':'observe_hypothesize_search_evaluate','analysis_status':result.get('status'),'confidence':result.get('confidence'),'search_counts':dict(search_counts),'candidate_count':len(candidates),'gap_count':len(gaps),'stop_reasons':result.get('stop_reasons') or [],'census_reused':result.get('geometry_candidates_origin')=='EXACT_COMPLETE_FROZEN_CENSUS','census_witness':bool(cache),'coverage_complete':False,'canonical_changes':0}
            requests=recovery_requests(result,identity)
            summary['recovery_request_count']=len(requests)
            summary['existing_verified_absence_count']=sum(s.get('status')=='verified_absence' for s in searches if isinstance(s,dict))
            iteration=1
            write_iteration(db,row,identity,job['policy_sha'],iteration,summary,items_from(result,cache)+[('recovery_request',r) for r in requests])
        else:
            summary=json.loads(row['summary_json'] or '{}')
        consumed=stored_receipts(db,row)
        new=[r for r in exact if r['receipt_sha256'] not in consumed]
        new_held=[r for r in held if r.get('receipt_sha256') and r.get('receipt_sha256') not in consumed]
        pending_receipts=new+new_held
        if pending_receipts and iteration<max_iterations:
            iteration+=1
            # Existing local OCR read receipts are evidence, not proof of an event or of absence.
            summary={**summary,'phase':'recovery_evidence_next_observation','receipt_count':len(consumed)+len(new),'held_receipts':len(held),'recovery_pending_validation':True,'coverage_complete':False,'canonical_changes':0}
            items=[('recovery_receipt',r) for r in new] + [('held_receipt',r) for r in new_held]
            write_iteration(db,row,identity,job['policy_sha'],iteration,summary,items,(r['receipt_sha256'] for r in pending_receipts))
        has_uncertainty=bool(summary.get('candidate_count') or summary.get('gap_count') or summary.get('stop_reasons') or exact or held)
        if pending_receipts and iteration>=max_iterations and not set(r['receipt_sha256']for r in pending_receipts)<=stored_receipts(db,row):
            status,reason='HOLD','iteration_budget_exhausted'
        elif exact or held:
            status,reason='HOLD','recovery_receipt_requires_independent_admission'
        elif has_uncertainty:
            status,reason='HOLD','unresolved_expectations_or_gaps'
        else:
            status,reason='COMPLETE_ANALYSIS','no_new_evidence'
        checkpoint(db,row,identity,iteration,status,reason,{**summary,'analysis_status':status,'stop_reason':reason,'coverage_complete':False},revision)
    return status


def progress(db,job_id,elapsed,base=None):
    lots=defaultdict(Counter)
    for r in db.execute('SELECT lot,status,COUNT(*) n FROM pages WHERE job_id=? GROUP BY lot,status',(job_id,)):
        lots[r['lot']][r['status']]=r['n']
    counts=Counter()
    for stats in lots.values():counts.update(stats)
    total=sum(counts.values());done=total-counts['PENDING'];batch=max(0, done-(base or 0));rate=batch/elapsed if elapsed>0 else 0
    return {'total':total,'done':done,'pending':counts['PENDING'],'counts':dict(counts),'lots':{k:dict(v) for k,v in lots.items()},'seconds':round(elapsed,2),'pages_per_second':round(rate,3),'eta_seconds':round(counts['PENDING']/rate,1) if rate else None,'coverage_complete_claimed':False,'canonical_changes':0}


def execute(workspace,runs_root,block,*,evaluator=None,receipt_adapter=None,census_path=None,census_sha=None,resume=False,new_job=False,max_pages=None,max_seconds=None,max_iterations=DEFAULT_MAX_ITERATIONS,batch_size=15,progress_every=100,progress_fn=None):
    if evaluator is None:
        from core.workspace.analysis_expectations import evaluate_page as evaluator
    if receipt_adapter is None:
        try:
            from core.workspace.analysis_recovery import iter_recovery_receipts as receipt_adapter
        except ImportError:
            receipt_adapter=None
    if max_iterations<1 or max_iterations>10 or batch_size<1 or progress_every<1 or (max_pages is not None and max_pages<1) or (max_seconds is not None and max_seconds<=0):
        raise ValueError('invalid_analysis_budget')
    home=block_dir(runs_root,block)
    policy_sha=policy_identity(evaluator,receipt_adapter)
    with run_lease(home/'analysis.lock'),closing(initialize(home/'analysis.sqlite')) as db:
        census=load_census(census_path,census_sha)
        job=latest(db,block)
        if resume:
            if not job:raise ValueError('no_resumable_analysis_job')
            if job['policy_sha']!=policy_sha:raise ValueError('analysis_policy_changed_new_job_required')
            if json.loads(job['summary_json']).get('census_sha256')!=census_sha:raise ValueError('analysis_census_changed_new_job_required')
        elif job and not new_job:
            raise ValueError('existing_analysis_job_use_resume_or_new_job')
        else:
            job=start_job(db,workspace,block,policy_sha,census_sha,census)
        jid=job['job_id'];started=time.monotonic();base=progress(db,jid,0)['done'];processed=0
        with snapshot(workspace) as live: revision=Workspace._revision(live)
        receipts=receipt_index(receipt_adapter,block,runs_root,revision)
        def publish(status):
            info=progress(db,jid,time.monotonic()-started,base)
            info.update(job_id=jid,block=block,snapshot_revision=job['snapshot_revision'],status=status,census_sha256=census_sha,receipt_pages=len(receipts),receipt_adapter_available=receipt_adapter is not None)
            with db:db.execute('UPDATE jobs SET status=?,updated=?,summary_json=? WHERE job_id=?',(status,now(),dump(info),jid))
            if progress_fn:progress_fn(info)
            return info
        def budget():return (max_pages is not None and processed>=max_pages) or (max_seconds is not None and time.monotonic()-started>=max_seconds)
        manifest_cache={}
        try:
            publish('RUNNING')
            # Resume completed page analysis only for new external receipts, never duplicate an old attempt.
            retry=[];retried=set();last_refresh=time.monotonic();final_refresh=False
            def queue_receipts():
                queued={(r['lot'],r['ref'])for r in retry}
                for (lot,ref),rs in receipts.items():
                    if (lot,ref) in queued or (lot,ref) in retried:continue
                    row=db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(jid,lot,ref)).fetchone()
                    if row and row['status'] in ('COMPLETE_ANALYSIS','HOLD') and row['iteration_count'] and row['iteration_count']<max_iterations:
                        if any(r.get('receipt_sha256') and r.get('receipt_sha256') not in stored_receipts(db,row) for r in rs):retry.append(row)
            if resume:queue_receipts()
            while not budget():
                if receipt_adapter and time.monotonic()-last_refresh>=300:
                    with snapshot(workspace) as snap: revision=Workspace._revision(snap)
                    receipts=receipt_index(receipt_adapter,block,runs_root,revision);last_refresh=time.monotonic();queue_receipts()
                rows=db.execute("SELECT * FROM pages WHERE job_id=? AND status='PENDING' ORDER BY priority,lot,ref LIMIT ?",(jid,batch_size)).fetchall()
                if not rows:
                    if not final_refresh and receipt_adapter:
                        with snapshot(workspace) as snap:revision=Workspace._revision(snap)
                        receipts=receipt_index(receipt_adapter,block,runs_root,revision);queue_receipts();final_refresh=True
                    rows=retry[:batch_size];retry=retry[batch_size:]
                    retried.update((r['lot'],r['ref'])for r in rows)
                if not rows:break
                with snapshot(workspace) as live:
                    for row in rows:
                        if budget():break
                        try:analyze_page(db,live,row,job,evaluator,census,receipts.get((row['lot'],row['ref']),[]),max_iterations,manifest_cache)
                        except (ValueError,KeyError,TypeError,sqlite3.Error) as exc:
                            # No previous page iteration is lost; identity is never guessed after failure.
                            identity={k:row[k] for k in ('source_digest','layout_revision','page_sha')};identity['predecessor']=json.loads(row['predecessor_json']) if row['predecessor_json'] else None
                            with db:checkpoint(db,row,identity,row['iteration_count'],'ERROR',type(exc).__name__,{'analysis_status':'ERROR','coverage_complete':False,'error_code':type(exc).__name__},Workspace._revision(live))
                        processed+=1
                        if processed%progress_every==0:publish('RUNNING')
            counts=progress(db,jid,0)['counts']
            status='PAUSED_BUDGET' if counts.get('PENDING') or retry else ('COMPLETE_WITH_HOLD' if any(counts.get(k) for k in ('HOLD','STALE','ERROR')) else 'COMPLETE_ANALYSIS')
            return publish(status)
        except KeyboardInterrupt:
            return publish('PAUSED_BUDGET')
        except BaseException:
            publish('ERROR')
            raise
        finally:
            if census:census[0].close()
