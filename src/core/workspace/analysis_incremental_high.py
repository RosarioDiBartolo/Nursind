"""Incremental high-value-only census of new immutable Analyze Documents traces."""
from collections import Counter,defaultdict
import json
from pathlib import Path
import sqlite3
from time import monotonic

from core.documents import ocr_recovery_policy
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_recovery_queue as q
from core.workspace import analysis_request_recovery as recovery
from core.workspace.analysis_orientation_followup import exact_atomic
from core.workspace.geometry_recovery import need,seal,verify,page_eligibility
from core.workspace.recovery_plan import box

SCHEMA='nursind.incremental_high_recovery.v1'
DDL="""
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS seen(job TEXT,lot TEXT,ref TEXT,source TEXT,page_no INTEGER,trace_sha TEXT,page_sha TEXT,predecessor TEXT,prior_sha TEXT,counts TEXT NOT NULL,PRIMARY KEY(job,lot,ref));
CREATE TABLE IF NOT EXISTS targets(job TEXT,lot TEXT,ref TEXT,roi TEXT,kind TEXT,payload TEXT NOT NULL,PRIMARY KEY(job,lot,ref,roi),UNIQUE(job,roi));
CREATE INDEX IF NOT EXISTS seen_source ON seen(source,page_no);
"""


def policy():
    return fingerprint([SCHEMA,Path(__file__).read_text(encoding='utf-8-sig'),q.policy(),recovery.policy()])


def initialize(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path)
    db.row_factory=sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript(DDL)
    md=dict(db.execute('SELECT key,value FROM metadata'))
    need(not md or md.get('schema')==SCHEMA,'incremental_schema_changed')
    with db:
        db.execute('INSERT OR IGNORE INTO metadata VALUES(?,?)',('schema',SCHEMA))
        if md.get('policy')!=policy():
            db.execute('DELETE FROM targets');db.execute('DELETE FROM seen')
            db.execute('INSERT OR REPLACE INTO metadata VALUES(?,?)',('policy',policy()))
    return db


def archive_boundary(db,job,old_report):
    """Bind the old captured prefix, not merely a guessed count of pages."""
    report=verify(json.loads(Path(old_report).read_bytes()))
    n=report['snapshot_completed_pages']
    need(report['job_id']==job and report['examined_pages']==n,'incremental_old_capture_scope')
    rows=db.execute('SELECT rowid,lot,ref FROM iterations WHERE job_id=? AND iteration=1 ORDER BY rowid LIMIT ?',(job,n)).fetchall()
    need(len(rows)==n,'incremental_old_capture_incomplete')
    actual=db.execute("""WITH captured AS (SELECT lot,ref FROM iterations WHERE job_id=? AND iteration=1 ORDER BY rowid LIMIT ?)
            SELECT count(*) FROM captured c JOIN evidence e ON e.job_id=? AND e.lot=c.lot AND e.ref=c.ref AND e.iteration=1 AND e.kind='candidates'""",(job,n,job)).fetchone()[0]
    need(actual==report['counts']['CANDIDATE_RECORDS'],'incremental_old_candidate_count_changed')
    return dict(job_id=job,previous_pages=n,previous_candidate_records=actual,boundary=rows[-1][0],
                inventory_sha256=fingerprint([list(r) for r in rows]),report_sha256=file_digest(old_report))


def field(db,job,lot,ref,kind):
    row=db.execute('SELECT evidence_id,payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=1 AND kind=?',(job,lot,ref,kind)).fetchone()
    if not row:return None
    v=analysis.unpack_payload(row[1]);need(fingerprint([kind,v])==row[0],'incremental_trace_field_changed')
    return v


def lexical_candidates(db,row,job):
    result=[];n=0
    for eid,raw in db.execute("SELECT evidence_id,payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=1 AND kind='candidates'",(job,row['lot'],row['ref'])):
        n+=1;c=analysis.unpack_payload(raw)
        reason,priority=q.classify(c,{'date':c.get('expected_date') or 'bound-later','date_bound':True,'date_evidence_word_indices':[]},{})
        if priority in (0,1):
            need(fingerprint(['candidates',c])==eid,'incremental_candidate_trace_changed')
            result.append((eid,c))
    return n,result


def prior_witness(index,source,page):
    rows=index.execute('SELECT r.*,f.sha FROM regions r JOIN files f ON f.path=r.path WHERE r.source=? AND r.page=? ORDER BY r.path,r.ordinal',(source,page)).fetchall()
    return rows,fingerprint([list(r) for r in rows])


def row_context(hypotheses):
    grouped=defaultdict(list)
    for r in hypotheses.get('rows',[]):
        if r.get('line_id'):grouped[r['line_id']].append(r)
    return ({k:v[0] for k,v in grouped.items() if len(v)==1},
            {r['lane_id']:r for r in hypotheses.get('columns',[]) if r.get('lane_id')})


def observed_direction(c,lanes):
    literal=ocr_recovery_policy.explicit_clock(c.get('text',''),exact=True) or ocr_recovery_policy.glyph_clock(c.get('text',''))
    lane=lanes.get(c.get('lane_id')) or {}
    direction=literal[0] if literal else lane.get('direction') if lane.get('support') in ('header_plus_peer','repeated_explicit_lane') and len(set(lane.get('peer_lines',[]))-{c.get('line_id')})>=3 else None
    time=f'{literal[1]:02}:{literal[2]:02}' if literal and literal[3] else None
    if time is None and q.CLOCK.fullmatch(str(c.get('text','')).strip()):
        digits=str(c['text']).replace('.',':').replace(',',':').split(':');time=f'{int(digits[0]):02}:{int(digits[1]):02}'
    return direction,time


def inspect(index,live,workspace,row,job,priors):
    counts=Counter()
    n,lexical=lexical_candidates(live,row,job['job_id'])
    counts['CANDIDATE_RECORDS']+=n;counts['HIGH_LEXICAL_RECORDS']+=len(lexical)
    if not lexical:return counts,[],'NO_HIGH_LEXICAL'
    lot,ref=row['lot'],row['ref'];source=row['source_digest'];layout=row['layout_revision'];pn=int(ref.rsplit('#p',1)[-1])
    geo=field(live,job['job_id'],lot,ref,'geometry') or {}
    if not source or not layout or not geo.get('width') or not geo.get('height'):
        counts['HOLD_UNBOUND_PAGE']+=len(lexical);return counts,[],'BOUND_PRIOR'
    candidates=[]
    for eid,c in lexical:
        prior,_=q.prior_class(c,geo,source,layout,pn,priors)
        if prior:counts[prior]+=1;continue
        candidates.append((eid,c))
    if not candidates:return counts,[],'BOUND_PRIOR'
    rows,lanes=row_context(field(live,job['job_id'],lot,ref,'hypotheses') or {})
    tokens={x['word_index']:x for x in field(live,job['job_id'],lot,ref,'observed_tokens') or []}
    filtered=[]
    for eid,c in candidates:
        family,priority=q.classify(c,rows.get(c.get('line_id')),geo)
        if priority not in (0,1):counts['HOLD_ROW_ROLE_OR_NOT_STRONG']+=1;continue
        if any(tokens.get(i,{}).get('effective_event_ids') for i in c['word_indices']):
            counts['ALREADY_EFFECTIVE_TOKEN']+=1;continue
        direction,time=observed_direction(c,lanes)
        if direction not in ('E','U'):counts['HOLD_DIRECTION']+=1;continue
        if time=='24:00':counts['HOLD_MIDNIGHT']+=1;continue
        if len(c['word_indices'])>2:counts['HOLD_MULTI_TOKEN']+=1;continue
        filtered.append((eid,c,family,priority,direction,time))
    if not filtered:return counts,[],'BOUND_PRIOR'
    # Only genuinely high-value survivors cause expensive exact page/trace
    # decoding; blank axes and all other pages are never traversed here.
    try:
        _,page,raw_layout,identity=analysis.exact_page(workspace,row,{})
        if page_eligibility(page,{}):counts['HOLD_PAGE_LIMITATION']+=len(filtered);return counts,[],'BOUND_PRIOR'
        need(all(identity[k]==row[k] for k in ('source_digest','layout_revision','page_sha')),'incremental_identity_changed')
        trace,outcome=recovery.trace_evidence(live,row,job['job_id'],identity,job['policy_sha'])
    except (ValueError,TypeError,KeyError,IndexError):
        counts['HOLD_CURRENT_PREDECESSOR_OR_TRACE']+=len(filtered);return counts,[],'BOUND_PRIOR'
    counts['EXACT_TRACE_PAGES']+=1
    ready=[json.loads(r[0]) for r in workspace.execute('SELECT payload FROM ready_projection WHERE lot=? AND ref=?',(lot,ref))]
    searches={s['search_id']:s for seq in trace['searches'] for s in seq}
    output=[]
    for eid,c,family,priority,direction,time in filtered:
        date=rows[c['line_id']]['date']
        if time and any(x.get('event_kind')==direction and x.get('event_time_hhmm')==time and str(x.get('event_ts',''))[:10]==date for x in ready):
            counts['HOLD_POSSIBLE_EXISTING_TUPLE']+=1;continue
        links=[s for s in searches.values() if c['candidate_id'] in s.get('candidate_ids',[]) and s.get('confidence',{}).get('semantic') in ('BOUND_ROW_DATE','BOUND_ROW_DATE_SUPPORTED_LANE') and s.get('line_id')==c.get('line_id') and s.get('expected_date')==date and s.get('row_id') and box(s.get('search_bbox')) and set(c['word_indices'])<=set(s.get('word_indices',[])) and s['search_bbox'][0]<=c['bbox'][0] and s['search_bbox'][1]<=c['bbox'][1] and s['search_bbox'][2]>=c['bbox'][2] and s['search_bbox'][3]>=c['bbox'][3] and (c.get('kind')=='OCR_TOKEN_RECOVERY' or s.get('lane_id')==c.get('lane_id'))]
        if not links:counts['HOLD_NO_BOUND_SEARCH']+=1;continue
        atom=exact_atomic(trace,identity,{'candidate':c})
        if atom is None:counts['HOLD_NO_UNIQUE_REQUEST']+=1;continue
        request,actual,search=atom
        if recovery.decide(page,raw_layout,request,actual,search)!='LOCAL_OCR':
            counts['HOLD_CURRENT_REQUEST_POLICY']+=1;continue
        i=recovery.make_identity(lot,ref,page,identity,request,actual,search)
        rotation=geo.get('rotation_ccw')
        kind='DIRECT_KNOWN_ROTATION_PENDING_CROP_PREFLIGHT' if rotation in (0,90,180,270) else 'HOLD_ROTATION_UNPROVEN'
        if any(q.overlap(c['bbox'],r['candidate']['bbox']) or set(c['word_indices'])&set(r['candidate']['word_indices']) for r in output):
            counts['HOLD_OVERLAPPING_NEW_ROI']+=1;continue
        output.append(dict(lot=lot,ref=ref,source_digest=source,layout_revision=layout,page_sha=identity['page_sha'],predecessor=identity['predecessor'],
                           date=date,direction=direction,candidate=c,search_ids=sorted(s['search_id'] for s in links),roi_id=i['roi_id'],evidence_id=eid,
                           trace_output_digest=outcome,request_sha256=fingerprint(request),kind=kind,family=family,priority=priority,
                           publication='none'))
        counts[kind]+=1
    return counts,output,'BOUND_PRIOR'
def census(index,db,analysis_db,workspace_path,job_id,old_report,*,max_pages=None):
    """Fixed inventory after the archived boundary; cache exact per-source prior witness."""
    need(max_pages is None or type(max_pages) is int and max_pages>0,'incremental_sample_budget')
    with analysis.snapshot(analysis_db) as live:
        job=live.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,'Blocco 1')).fetchone()
        need(job is not None,'incremental_job_missing')
        boundary=archive_boundary(live,job_id,old_report)
        rows=live.execute("""SELECT p.*,i.output_digest AS initial_output_digest
                            FROM iterations i JOIN pages p ON p.job_id=i.job_id AND p.lot=i.lot AND p.ref=i.ref
                            WHERE i.job_id=? AND i.iteration=1 AND i.rowid>? AND p.status IN ('HOLD','COMPLETE_ANALYSIS')
                            ORDER BY i.rowid""",(job_id,boundary['boundary'])).fetchall()
    inventory=[dict(r) for r in rows];total=len(inventory)
    if max_pages is not None:inventory=inventory[:max_pages]
    with analysis.snapshot(workspace_path) as live:revision=analysis.Workspace._revision(live)
    old=dict(db.execute('SELECT key,value FROM metadata'))
    need('boundary' not in old or json.loads(old['boundary'])==boundary,'incremental_archive_boundary_changed')
    with db:
        db.execute('INSERT OR REPLACE INTO metadata VALUES(?,?)',('boundary',json.dumps(boundary,sort_keys=True)))
        if old.get('workspace_revision')!=str(revision):
            db.execute('DELETE FROM seen');db.execute('DELETE FROM targets')
            db.execute('INSERT OR REPLACE INTO metadata VALUES(?,?)',('workspace_revision',str(revision)))
    start=monotonic();counts=Counter();cached=0
    for offset in range(0,len(inventory),200):
        with analysis.snapshot(analysis_db) as live,analysis.snapshot(workspace_path) as workspace,db:
            need(analysis.Workspace._revision(workspace)==revision,'incremental_workspace_revision_changed')
            for row in inventory[offset:offset+200]:
                lot,ref=row['lot'],row['ref']
                try:pn=int(ref.rsplit('#p',1)[-1])
                except ValueError:counts['HOLD_INVALID_PAGE_REFERENCE']+=1;continue
                previous=db.execute('SELECT trace_sha,page_sha,predecessor,prior_sha,counts FROM seen WHERE job=? AND lot=? AND ref=?',(job_id,lot,ref)).fetchone()
                exact_previous=previous and previous['trace_sha']==row['initial_output_digest'] and previous['page_sha']==row['page_sha'] and previous['predecessor']==row['predecessor_json']
                if exact_previous and previous['prior_sha']=='NO_HIGH_LEXICAL':
                    counts.update(json.loads(previous['counts']));cached+=1;continue
                priors,witness=prior_witness(index,row['source_digest'],pn)
                if exact_previous and previous['prior_sha']==witness:
                    counts.update(json.loads(previous['counts']));cached+=1;continue
                try:c,targets,mode=inspect(index,live,workspace,row,job,priors)
                except (ValueError,TypeError,KeyError,IndexError) as exc:
                    c=Counter({'HOLD_TRACE_'+type(exc).__name__:1});targets=[];mode='BOUND_PRIOR'
                db.execute('DELETE FROM targets WHERE job=? AND lot=? AND ref=?',(job_id,lot,ref))
                for t in targets:
                    if db.execute('SELECT 1 FROM targets WHERE job=? AND roi=?',(job_id,t['roi_id'])).fetchone():
                        c[t['kind']]-=1;c['HOLD_DUPLICATE_PHYSICAL_ROI']+=1;continue
                    db.execute('INSERT INTO targets VALUES(?,?,?,?,?,?)',(job_id,lot,ref,t['roi_id'],t['kind'],json.dumps(seal(t))))
                db.execute('INSERT OR REPLACE INTO seen VALUES(?,?,?,?,?,?,?,?,?,?)',
                           (job_id,lot,ref,row['source_digest'],pn,row['initial_output_digest'],row['page_sha'],row['predecessor_json'],
                            'NO_HIGH_LEXICAL' if mode=='NO_HIGH_LEXICAL' else witness,json.dumps(c)))
                counts.update(c)
        if (offset+200)%1000==0:print(f'New B1 high-value traces {min(offset+200,len(inventory))}/{len(inventory)}',flush=True)
    with analysis.snapshot(workspace_path) as live:need(analysis.Workspace._revision(live)==revision,'incremental_revision_changed_after_scan')
    direct=counts['DIRECT_KNOWN_ROTATION_PENDING_CROP_PREFLIGHT'];unknown=counts['HOLD_ROTATION_UNPROVEN']
    return seal(dict(schema=SCHEMA,workspace_revision=revision,previous_capture=boundary,new_snapshot_pages=total,
                     examined_new_pages=len(inventory),cached_pages=cached,counts=dict(counts),direct_known_rotation=direct,
                     strong_unknown_rotation=unknown,stop_reason='NO_HIGH_VALUE' if direct+unknown==0 else 'EXACT_CROP_OR_SOURCE_PROOF_REQUIRED',
                     seconds=round(monotonic()-start,3),publication='none'))
