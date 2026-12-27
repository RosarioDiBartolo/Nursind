"""Persistent, read-only-trace recovery triage; queue entries require later exact admission."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import sqlite3
from time import monotonic

from core.documents import ocr_recovery_policy
from core.pipeline.fingerprints import fingerprint
from core.workspace import analyze_documents as analysis
from core.workspace.analysis_recovery import source_paths,normalized
from core.workspace.analysis_request_recovery import output_root,receipt_view
from core.workspace.expected_punch_gaps import QUALIFIER
from core.workspace.geometry_recovery import need,verify,seal,page_from,page_eligibility,predecessor
from core.workspace.geometry_recovery_high import CAUSAL,CLOCK,COMPACT
from core.workspace.recovery_plan import box

SCHEMA='nursind.targeted_recovery_queue.v1'
DDL="""
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY,size INTEGER NOT NULL,mtime INTEGER NOT NULL,sha TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS regions(path TEXT NOT NULL,ordinal INTEGER NOT NULL,source TEXT NOT NULL,page INTEGER NOT NULL,layout TEXT NOT NULL,words TEXT NOT NULL,bbox TEXT NOT NULL,raw TEXT,receipt TEXT NOT NULL,status TEXT NOT NULL,family TEXT NOT NULL,PRIMARY KEY(path,ordinal));
CREATE INDEX IF NOT EXISTS regions_source ON regions(source,page);
CREATE TABLE IF NOT EXISTS page_census(block TEXT NOT NULL,job TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,output_digest TEXT NOT NULL,page_sha TEXT NOT NULL,predecessor TEXT NOT NULL,counts TEXT NOT NULL,PRIMARY KEY(block,job,lot,ref));
CREATE TABLE IF NOT EXISTS queue(block TEXT NOT NULL,job TEXT NOT NULL,lot TEXT NOT NULL,ref TEXT NOT NULL,output_digest TEXT NOT NULL,roi_id TEXT NOT NULL,priority INTEGER NOT NULL,classification TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(block,job,lot,ref,roi_id));
CREATE INDEX IF NOT EXISTS queue_priority ON queue(block,job,priority,lot,ref);
"""


def policy():
    return fingerprint([SCHEMA,Path(__file__).read_text(encoding="utf-8-sig")])


def initialize(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path)
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript(DDL)
    current=dict(db.execute('SELECT key,value FROM metadata'))
    need(not current or current.get('schema')==SCHEMA,'queue_index_schema_changed')
    with db:
        db.execute('INSERT OR IGNORE INTO metadata VALUES(?,?)',('schema',SCHEMA))
        if current.get('policy')!=policy():
            # Classification policy may evolve independently of immutable
            # receipt indexing. Discard old queue estimates, preserve seals.
            db.execute('DELETE FROM queue');db.execute('DELETE FROM page_census')
            db.execute('INSERT OR REPLACE INTO metadata VALUES(?,?)',('policy',policy()))
    return db


def receipt_files(runs_root):
    for name in ('b1-row-token-recovery','b2-row-token-recovery'):
        yield from sorted((runs_root/'diagnostics/d11-rollout-20261226'/name/'pages').glob('*.json'))
    yield from source_paths(runs_root)
    for block in analysis.BLOCKS:
        yield from sorted((output_root(runs_root,block)/'regions').glob('*.json'))


def records(path,raw):
    if 'selection_identity' in raw:
        si=raw['selection_identity'];r=raw['result'];i=si['identity']
        need(fingerprint({'selection_identity':si,'result':r})==raw['checkpoint_sha256'],'queue_old_receipt_tampered')
        verify(r)
        for cell in r['results']:
            if not cell.get('readings'):continue
            yield dict(source=i['source_digest'],page=i['page_no'],layout=si['plan_layout_revision'],
                       words=[cell['word_index']],bbox=cell['bbox'],raw=cell['original'],receipt=raw['checkpoint_sha256'],
                       status=cell['status'],family='HISTORICAL_TOKEN')
    else:
        n=receipt_view(raw,path) if raw.get('schema')=='nursind.analysis_request_recovery.v1' else normalized(raw,path)
        i=n['region']
        yield dict(source=n['source_digest'],page=i['page_no'],layout=n['layout_revision'],words=i['word_indices'],bbox=i['bbox'],
                   raw=None,receipt=n['receipt_sha256'],status=n['status'],family='REGIONAL')


def refresh_receipts(db,runs_root):
    paths={str(p.resolve()):p for p in receipt_files(runs_root)}
    present={r[0] for r in db.execute('SELECT path FROM files')}
    counts=Counter()
    changed=False
    with db:
        for path in sorted(present-paths.keys()):
            db.execute('DELETE FROM regions WHERE path=?',(path,));db.execute('DELETE FROM files WHERE path=?',(path,))
            counts['removed']+=1;changed=True
        for name,path in paths.items():
            stat=path.stat();previous=db.execute('SELECT size,mtime,sha FROM files WHERE path=?',(name,)).fetchone()
            if previous and previous[:2]==(stat.st_size,stat.st_mtime_ns):
                counts['stat_reused']+=1;continue
            data=path.read_bytes();sha=hashlib.sha256(data).hexdigest();raw=json.loads(data);rows=list(records(path,raw))
            after=path.stat()
            need((stat.st_size,stat.st_mtime_ns)==(after.st_size,after.st_mtime_ns),'queue_receipt_changed_during_index')
            db.execute('DELETE FROM regions WHERE path=?',(name,))
            db.execute('INSERT OR REPLACE INTO files VALUES(?,?,?,?)',(name,stat.st_size,stat.st_mtime_ns,sha))
            db.executemany('INSERT INTO regions VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                           ((name,k,x['source'],x['page'],x['layout'],json.dumps(x['words']),json.dumps(x['bbox']),x['raw'],x['receipt'],x['status'],x['family']) for k,x in enumerate(rows)))
            counts['indexed_files']+=1;counts['indexed_regions']+=len(rows);changed=True
        if changed:
            # Atomically invalidate estimates based on a superseded receipt index.
            db.execute('DELETE FROM queue');db.execute('DELETE FROM page_census')
    return dict(counts)


def overlap(a,b):
    return min(a[2],b[2])>max(a[0],b[0]) and min(a[3],b[3])>max(a[1],b[1])


def prior_class(candidate,geometry,source,layout,page,priors):
    b=candidate['bbox'];physical=[v*geometry['width' if k%2==0 else 'height'] for k,v in enumerate(b)]
    candidate_words=set(candidate['word_indices'])
    exact=[];other=[]
    for r in priors:
        # Query was already constrained by verified source digest and page.
        words=set(json.loads(r['words']));raw_bbox=json.loads(r['bbox'])
        if not (words&candidate_words or overlap(physical,raw_bbox)):continue
        if r['layout']==layout and words==candidate_words and all(abs(x-y)<=1e-5 for x,y in zip(physical,raw_bbox)) and (r['raw'] is None or r['raw']==candidate.get('text')):
            exact.append(r['receipt'])
        else:other.append(r['receipt'])
    if exact:return 'PRIOR_EXACT_REGION',sorted(set(exact))
    if other:return 'HOLD_PRIOR_PHYSICAL_OR_LINEAGE_OVERLAP',sorted(set(other))
    return None,[]


def classify(c,row,geometry):
    """High-yield queue families; never infer a punch or automatically read."""
    raw=str(c.get('text','')).strip();confidence=c.get('ocr_confidence');d=c.get('disposition') or {}
    if d.get('covered'):return 'ALREADY_REPRESENTED',None
    if d.get('possible_value_ids') or d.get('event_ids') or d.get('priority') in ('LOW','HOLD'):
        return 'AMBIGUOUS_PHYSICAL_ASSOCIATION',None
    if QUALIFIER.search(raw):return 'SEMANTIC_QUALIFIER',None
    if CAUSAL.match(raw):return 'CAUSAL_OR_HEADER',None
    if not box(c.get('bbox')) or not c.get('word_indices'):return 'UNBOUND_GEOMETRY',None
    date=(row or {}).get('date')
    bound=bool(row and row.get('date_bound') and date)
    exact_clock=ocr_recovery_policy.explicit_clock(raw,exact=True)
    glyph=ocr_recovery_policy.glyph_clock(raw)
    low=type(confidence) in (int,float) and 0<=confidence<65
    date_word=bool(row and set(c['word_indices'])&set(row.get('date_evidence_word_indices',[])))
    if c.get('kind')=='OCR_TOKEN_RECOVERY':
        if low and date_word and bound:return 'DATE_ROLE_CONFIRMATION_NOT_MISSING',None
        if not bound:return 'WEAK_NO_EXACT_DAILY_ROW',None
        if exact_clock and (not exact_clock[3] or low) or glyph:
            return 'STRONG_EXPLICIT_CLOCK_TOKEN',0
        if low and CLOCK.fullmatch(raw):return 'STRONG_COLUMN_CLOCK_TOKEN',1
        if low and c.get('semantic_role')=='clock_line_token' and sum(ch.isdigit() for ch in raw)>=3 and len(raw)<=8:
            return 'MEDIUM_CLOCK_LINE_MALFORMED',3
        return 'WEAK_LOW_TOKEN_NOT_CLOCK',None
    if not bound or c.get('expected_date')!=date:return 'WEAK_NO_EXACT_DAILY_ROW',None
    if d.get('priority')!='HIGH':return 'WEAK_GEOMETRY_SUPPORT',None
    if exact_clock and exact_clock[3] and not low:return 'PARSER_RECHECK_LITERAL',None
    if glyph or (exact_clock and not exact_clock[3]) or (low and CLOCK.fullmatch(raw)):
        return 'STRONG_GEOMETRIC_CLOCK',0
    if low and sum(ch.isdigit() for ch in raw)>=3 and len(raw)<=8:
        return 'MEDIUM_CLOCK_LINE_MALFORMED',3
    if not low and (COMPACT.fullmatch(raw) or sum(ch.isdigit() for ch in raw)>=3 and len(raw)<=8):
        return 'MEDIUM_HIGH_CONFIDENCE_MALFORMED',4
    return 'WEAK_GEOMETRY_NONCLOCK',None
def page_evidence(live,row,job):
    it=live.execute('SELECT output_digest,summary_json FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job,row['lot'],row['ref'])).fetchone()
    need(it is not None,'queue_iteration_missing')
    vals=live.execute("SELECT evidence_id,kind,CASE WHEN kind IN ('candidates','geometry','hypotheses','searches','confidence','identity','observed_tokens') THEN payload_json END AS payload_json FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=1",(job,row['lot'],row['ref']))
    summary=json.loads(it['summary_json']);ids=[];data={};candidates=[]
    for r in vals:
        ids.append(r['evidence_id'])
        if r['kind'] not in ('candidates','geometry','hypotheses','searches','confidence','identity','observed_tokens'):continue
        value=analysis.unpack_payload(r['payload_json'])
        if r['kind']=='candidates':candidates.append((r['evidence_id'],value))
        else:
            need(fingerprint([r['kind'],value])==r['evidence_id'],'queue_trace_evidence_changed')
            data[r['kind']]=value
    need(fingerprint(dict(summary=summary,evidence_ids=sorted(ids)))==it['output_digest'],'queue_trace_output_changed')
    return data,candidates,it['output_digest']


def inspect_page(index,live,workspace,row,job,block):
    data,candidates,digest=page_evidence(live,row,job)
    geometry=data.get('geometry') or {}
    identity=data.get('identity') or {}
    counts=Counter();queue={}
    if not (geometry.get('width') and geometry.get('height') and identity.get('source_digest')==row['source_digest']
            and identity.get('layout_revision')==row['layout_revision'] and identity.get('effective_sha256')==row['page_sha']):
        counts['HOLD_PAGE_IDENTITY']+=1
        counts['CANDIDATES_ON_UNBOUND_PAGE']+=len(candidates)
        return counts,queue,digest
    grouped={}
    for r in data.get('hypotheses',{}).get('rows',[]):
        if r.get('line_id'):grouped.setdefault(r['line_id'],[]).append(r)
    rows={line:rs[0] for line,rs in grouped.items() if len(rs)==1}
    lanes={l['lane_id']:l for l in data.get('hypotheses',{}).get('columns',[]) if l.get('lane_id')}
    tokens={t['word_index']:t for t in data.get('observed_tokens',[]) if t.get('word_index') is not None}
    ready=None;pred=json.loads(row['predecessor_json']);current_page_valid=None
    # Exact current trace carries physical geometry, not a proof of source ink.
    page_no=int(row['ref'].rsplit('#p',1)[-1]);source=row['source_digest'];layout=row['layout_revision']
    priors=list(index.execute('SELECT * FROM regions WHERE source=? AND page=?',(source,page_no)))
    links={}
    for s in data.get('searches',[]):
        if s.get('confidence',{}).get('semantic') in ('BOUND_ROW_DATE','BOUND_ROW_DATE_SUPPORTED_LANE') and box(s.get('search_bbox')) and s.get('row_id') and s.get('expected_date'):
            for cid in s.get('candidate_ids',[]):links.setdefault(cid,[]).append(s)
        if s.get('kind')=='expected_punch_lane' and s.get('status')=='NO_TOKEN_FOUND_IN_FROZEN_OCR':
            counts['NO_TOKEN_LANE_UNVERIFIED']+=1
            if s.get('row_id') and s.get('lane_id') and s.get('expected_date') and box(s.get('search_bbox')):
                counts['NO_TOKEN_BOUND_BUT_UNSCREENED_INK']+=1
    seen=set()
    for eid,c in candidates:
        counts['CANDIDATE_RECORDS']+=1
        if not box(c.get('bbox')) or not c.get('word_indices'):
            counts['UNBOUND_GEOMETRY']+=1;continue
        roi=fingerprint([source,layout,page_no,c['bbox'],c['word_indices']])
        if roi in seen:
            counts['DUPLICATE_PHYSICAL_ROI']+=1;continue
        seen.add(roi)
        reason,priority=classify(c,rows.get(c.get('line_id')),geometry)
        if priority is not None and any(tokens.get(i,{}).get('effective_event_ids') for i in c['word_indices']):
            counts['ALREADY_REPRESENTED_TOKEN']+=1;continue
        if priority is not None:
            need(fingerprint(['candidates',c])==eid,'queue_candidate_evidence_changed')
            linked=[s for s in links.get(c['candidate_id'],[]) if s.get('line_id')==c.get('line_id') and
                    s.get('expected_date')==(rows.get(c.get('line_id')) or {}).get('date') and
                    set(c['word_indices'])<=set(s.get('word_indices',[])) and
                    s['search_bbox'][0]<=c['bbox'][0] and s['search_bbox'][1]<=c['bbox'][1] and
                    s['search_bbox'][2]>=c['bbox'][2] and s['search_bbox'][3]>=c['bbox'][3] and
                    (c.get('kind')=='OCR_TOKEN_RECOVERY' or s.get('lane_id')==c.get('lane_id'))]
            if not linked:
                counts['HOLD_NO_BOUND_SEARCH_'+reason]+=1;continue
            prior,witnesses=prior_class(c,geometry,source,layout,page_no,priors)
            if prior:
                counts[prior]+=1;counts['PRIOR_'+reason]+=1;continue
            if data.get('confidence',{}).get('semantic',{}).get('quality_state') not in ('READY','REVIEW_REQUIRED'):
                counts['HOLD_PAGE_STATE_'+reason]+=1;continue
            # Require independently observed E/U marker or strongly supported
            # explicit column direction, and a single bound chronological row.
            literal=ocr_recovery_policy.explicit_clock(c.get('text',''),exact=True) or ocr_recovery_policy.glyph_clock(c.get('text',''))
            lane=lanes.get(c.get('lane_id')) or {}
            direction=literal[0] if literal else lane.get('direction') if lane.get('support') in ('header_plus_peer','repeated_explicit_lane') and len(set(lane.get('peer_lines',[]))-{c.get('line_id')})>=3 else None
            if direction not in ('E','U'):
                counts['HOLD_DIRECTION_'+reason]+=1;continue
            if ready is None:
                values=[list(r) for r in workspace.execute('SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id',(row['lot'],row['ref']))]
                if fingerprint(values)!=pred['ready_sha256']:
                    ready=False
                else:
                    ready=[json.loads(r[1]) for r in values]
            if ready is False:
                counts['HOLD_CURRENT_READY_CHANGED_'+reason]+=1;continue
            # A matching tuple is ambiguous until physical occurrence proof;
            # never silently count it as a new punch or OCR it again.
            time=f'{literal[1]:02}:{literal[2]:02}' if literal and literal[3] else None
            if time is None and CLOCK.fullmatch(str(c.get('text','')).strip()):
                digits=str(c['text']).replace('.',':').replace(',',':').split(':')
                time=f'{int(digits[0]):02}:{int(digits[1]):02}'
            date=(rows.get(c.get('line_id')) or {}).get('date')
            if time and any(x.get('event_kind')==direction and x.get('event_time_hhmm')==time and
                            str(x.get('event_ts',''))[:10]==date for x in ready):
                counts['HOLD_POSSIBLE_EXISTING_TUPLE']+=1;continue
            if time=='24:00':
                counts['HOLD_MIDNIGHT_BOUNDARY']+=1;continue
            if len(c['word_indices'])>2:
                counts['HOLD_MULTI_TOKEN']+=1;continue
            if geometry.get('rotation_ccw') not in (0,90,180,270):
                counts['HOLD_ROTATION_'+reason]+=1;continue
            if current_page_valid is None:
                current=page_from(workspace,row['lot'],row['ref'])
                current_page_valid=(fingerprint(current)==row['page_sha'] and predecessor(workspace,row['lot'],row['ref'])==pred and not page_eligibility(current,{}))
            if not current_page_valid:
                counts['HOLD_CURRENT_PAGE_LIMITATION_OR_PREDECESSOR']+=1;continue
            payload=dict(schema=SCHEMA,admission='REQUIRES_CURRENT_EXACT_REQUEST_AND_PREDECESSOR',block=block,job_id=job,
                         lot=row['lot'],ref=row['ref'],source_digest=source,layout_revision=layout,page_sha=row['page_sha'],
                         predecessor=json.loads(row['predecessor_json']),trace_output_digest=digest,evidence_id=eid,
                         candidate_id=c['candidate_id'],search_ids=sorted(s['search_id'] for s in linked),bbox_normalized=c['bbox'],word_indices=c['word_indices'],
                         printed_date=(rows.get(c.get('line_id')) or {}).get('date'),family=reason,priority=priority,
                         candidate=c,direction_evidence=direction,prior_receipts=witnesses,publication='none')
            queue[roi]=(priority,reason,seal(payload))
        counts[reason]+=1
    return counts,queue,digest


def census(index,analysis_db,workspace_path,block,job_id=None,max_pages=None):
    """Fixed inventory of trace-complete pages; short read transactions per batch."""
    with analysis.snapshot(analysis_db) as live:
        j=(live.execute('SELECT * FROM jobs WHERE job_id=? AND block=?',(job_id,block)).fetchone()
           if job_id else analysis.latest(live,block))
        need(j is not None,'queue_job_missing');job=j['job_id']
        rows=live.execute("""SELECT lot,ref,source_digest,layout_revision,page_sha,predecessor_json
                            FROM pages WHERE job_id=? AND iteration_count>0 AND status IN ('HOLD','COMPLETE_ANALYSIS')
                            ORDER BY lot,ref""",(job,)).fetchall()
    inventory=[dict(r) for r in rows];total=len(inventory)
    if max_pages is not None:inventory=inventory[:max_pages]
    counts=Counter();start=monotonic();cached=0
    with analysis.snapshot(workspace_path) as live: revision=analysis.Workspace._revision(live)
    existing=index.execute("SELECT value FROM metadata WHERE key='workspace_revision'").fetchone()
    if not existing or existing[0]!=str(revision):
        with index:
            index.execute('DELETE FROM queue');index.execute('DELETE FROM page_census')
            index.execute("INSERT OR REPLACE INTO metadata VALUES('workspace_revision',?)",(str(revision),))
    for offset in range(0,len(inventory),200):
        with analysis.snapshot(analysis_db) as live,analysis.snapshot(workspace_path) as workspace,index:
            need(analysis.Workspace._revision(workspace)==revision,'queue_workspace_revision_changed')
            for row in inventory[offset:offset+200]:
                lot,ref=row['lot'],row['ref']
                previous=index.execute('SELECT output_digest,page_sha,predecessor,counts FROM page_census WHERE block=? AND job=? AND lot=? AND ref=?',(block,job,lot,ref)).fetchone()
                exact_out=live.execute('SELECT output_digest FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job,lot,ref)).fetchone()
                if previous and exact_out and previous['output_digest']==exact_out[0] and previous['page_sha']==row['page_sha'] and previous['predecessor']==row['predecessor_json']:
                    counts.update(json.loads(previous['counts']));cached+=1;continue
                try:c,q,digest=inspect_page(index,live,workspace,row,job,block)
                except (ValueError,TypeError,KeyError,IndexError) as exc:
                    c=Counter({'HOLD_TRACE_'+type(exc).__name__:1});q={};digest='HOLD'
                index.execute('DELETE FROM queue WHERE block=? AND job=? AND lot=? AND ref=?',(block,job,lot,ref))
                index.executemany('INSERT INTO queue VALUES(?,?,?,?,?,?,?,?,?)',
                                  ((block,job,lot,ref,digest,roi,priority,kind,json.dumps(payload)) for roi,(priority,kind,payload) in q.items()))
                index.execute('INSERT OR REPLACE INTO page_census VALUES(?,?,?,?,?,?,?,?)',
                              (block,job,lot,ref,digest,row['page_sha'] or '',row['predecessor_json'] or '{}',json.dumps(c)))
                counts.update(c)
        if (offset+200)%1000==0:print(f'Queue {block}: {min(offset+200,len(inventory))}/{len(inventory)} trace pages',flush=True)
    eligible_families=('STRONG_EXPLICIT_CLOCK_TOKEN','STRONG_COLUMN_CLOCK_TOKEN','STRONG_GEOMETRIC_CLOCK','MEDIUM_CLOCK_LINE_MALFORMED','MEDIUM_HIGH_CONFIDENCE_MALFORMED')
    by_priority={k:counts[k] for k in eligible_families if counts[k]>0}
    default_strong=sum(v for k,v in by_priority.items() if k.startswith('STRONG_'))
    return seal(dict(schema=SCHEMA,block=block,job_id=job,workspace_revision=revision,snapshot_completed_pages=total,examined_pages=len(inventory),
                     cached_pages=cached,counts=dict(counts),queue_counts=by_priority,default_strong=default_strong,stop_reason='NO_DEFAULT_STRONG' if not default_strong else 'INDEPENDENT_VISUAL_SAMPLE_REQUIRED',seconds=round(monotonic()-start,3),
                     interpretation='trace_only_candidate_upper_bound_not_current_admission',publication='none'))
