"""Astra coverage obligations and recovery orchestration, proposal-only."""
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from hashlib import sha256
import json
import logging
from pathlib import Path
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation, current_operation
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as adapter
from core.workspace import analysis_recovery_queue as historical
from core.punch_coverage.contract import FRAME, check_box

logger = logging.getLogger(__name__)
SCHEMA = 'nursind.coverage_obligations.v1'
MAX_PER_PAGE = 4
MAX_PER_BATCH = 30
POSITIVE = {'COVERED_EVENT', 'PHYSICALLY_BLANK', 'POSITIVELY_NONPUNCH'}
BLOCKS = ('Blocco 1', 'Blocco 2-input')


def policy_digest():
    # The request and receipt policies are semantic dependencies of a queue.
    return fingerprint([SCHEMA,file_digest(Path(__file__)),adapter.policy(),historical.policy()])


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def ro(path):
    db = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    return db


def unpack(raw):
    return json.loads(zlib.decompress(raw))


def pack(obj):
    return zlib.compress(json.dumps(obj, ensure_ascii=False, allow_nan=False).encode(), 1)


def bbox(value):
    try:
        return list(check_box(value))
    except (ValueError, TypeError):
        return None


def overlap(a, b):
    return min(a[2], b[2]) > max(a[0], b[0]) and min(a[3], b[3]) > max(a[1], b[1])


def binding(lot, ref, page):
    rec = page['page_record']; geo = page['geometry']; ctx = page.get('integration_context') or {}; lay = ctx.get('spatial_context') or {}
    source = rec.get('source_digest'); rotation = geo.get('rotation_ccw'); layout = geo.get('layout_revision')
    bound = bool(source and not rec.get('source_mismatch') and ctx.get('page', {}).get('source_digest') == source and rotation in (0,90,180,270) and lay and fingerprint(lay) == layout and lay.get('rotation_ccw') == rotation and str(lay.get('page_no')) == str(rec.get('page_no')))
    return dict(lot=lot, ref=ref, source_digest=source, layout_revision=layout, page_no=int(rec['page_no']), page_sha=fingerprint(page), rotation_ccw=rotation, frame=FRAME if bound else None, width=geo.get('width'), height=geo.get('height'))


def obligation(identity, reason, evidence_id, region=None, words=(), producer=None, action='HOLD_EVIDENCE_REQUIRED', trace=None):
    region = bbox(region) if identity['frame'] == FRAME else None
    physical = [identity.get(k) for k in ('source_digest','page_no','layout_revision','rotation_ccw','frame')]
    # Distinct candidate occurrences may share a crop; only the execution queue deduplicates reads.
    key = [physical, region, sorted(set(words)), reason, evidence_id] if region else [identity['lot'],identity['ref'],reason,evidence_id]
    return dict(id=fingerprint([SCHEMA,key]), reason=reason, bbox=region, word_indices=sorted(set(words)), status='OPEN' if region or reason=='parser_replay_difference' else 'INDETERMINATE', proposal=action if region or reason=='parser_replay_difference' else 'HOLD_UNBOUND_FRAME_OR_REGION', producer=producer, evidence_id=evidence_id, trace=trace, proof=None)


def assess_positive(item, identity, proof):
    """Strict input contract for later independently verified admission, never an automatic closure."""
    require(proof.get('decision') in POSITIVE and proof.get('independent') is True, 'not_independent_positive_proof')
    require(identity['frame']==FRAME and item['bbox'] and proof.get('bbox')==item['bbox'], 'proof_region_mismatch')
    require(proof.get('obligation_id')==item['id'] and proof.get('identity_sha')==fingerprint(identity), 'proof_identity_mismatch')
    require(proof.get('raster_sha256') and proof.get('artifact_sha256') and proof.get('reviewer') and proof.get('visual_attestation'), 'proof_evidence_required')
    if proof['decision']=='COVERED_EVENT':
        require(proof.get('event_id') and proof.get('occurrence') and proof.get('exact_date') and proof.get('exact_time') and proof.get('direction') in ('E','U') and proof.get('physical_anchor'), 'proof_exact_event_required')
    elif proof['decision']=='PHYSICALLY_BLANK':
        require(proof.get('ink_absence_verified') is True, 'proof_blank_required')
    else:
        require(proof.get('positive_role') and proof.get('role_evidence'), 'proof_role_required')
    return dict(item, status=proof['decision'], proof=fingerprint(proof), proposal='NO_READ_PROPOSED')


def geometry_items(identity, candidate):
    e=candidate.get('geometry_evidence') or {}; c=e.get('candidate') or {}; anchor=candidate.get('anchor') or {}
    require(e.get('source_digest')==identity['source_digest'] and e.get('layout_revision')==identity['layout_revision'] and e.get('effective_page_sha256')==identity['page_sha'], 'geometry_identity_mismatch')
    boxes=anchor.get('boxes') or []; words=anchor.get('word_indices') or []
    # Geometry is obligation evidence, not automatically a valid local-OCR request.
    candidate_evidence=c.get('evidence') or {}; disposition=e.get('disposition') or {}
    supported=bool(c.get('date') and c.get('line_id') and candidate_evidence.get('lane') and candidate_evidence.get('rule')=='verified_dated_daily_row_and_expected_punch_lane' and disposition.get('priority')=='HIGH' and not e.get('semantic_hold') and not disposition.get('covered') and not disposition.get('event_ids') and not disposition.get('possible_value_ids'))
    action='PARSER_RECHECK' if (c.get('possible_clock_cores') or []) and not e.get('semantic_hold') else 'PROPOSE_GEOMETRY_BINDING' if supported else 'HOLD_NEEDS_TRACE_OR_VISUAL_PROOF'
    return obligation(identity,candidate['reason'],candidate['gap_id'],boxes[0] if len(boxes)==1 else None,words,'GEOMETRY',action,dict(gap_id=candidate['gap_id'],candidate_sha=fingerprint(candidate),expected_date=c.get('date'),daily_row=c.get('line_id'),lane_sha=fingerprint(candidate_evidence.get('lane'))))


def visual_items(identity, report):
    vi=report.get('identity') or {}; bound=report.get('frame_bound') is True
    if bound:
        require(identity['frame']==FRAME and report.get('coordinate_frame')==FRAME and all(vi.get(k)==identity.get(k) for k in ('source_digest','layout_revision','page_no','rotation_ccw','width','height')) and vi.get('page_key')==fingerprint([identity['lot'],identity['ref']]),'visual_identity_mismatch')
    for c in report.get('candidates',[]):
        words=[c['evidence']['word_index']] if 'word_index' in c.get('evidence',{}) else []
        action='PARSER_RECHECK' if c['kind']=='token_occurrence_not_accounted_for' else 'HOLD_NEEDS_TRACE_OR_VISUAL_PROOF'
        yield obligation(identity if bound else dict(identity,frame=None),c['kind'],c['id'],c.get('bbox'),words,'VISUAL',action,dict(raster_sha=report.get('raster_sha256'),candidate_sha=fingerprint(c),unbound_raster_bbox=c.get('bbox') if not bound else None))


def analyze_items(db, live, row, job, page, identity):
    _, exact, layout, ident=analysis.exact_page(live,row,{})
    require(fingerprint(exact)==identity['page_sha'] and ident['page_sha']==identity['page_sha'],'analysis_page_changed')
    trace,digest=adapter.trace_evidence(db,row,job['job_id'],ident,job['policy_sha'])
    results=[]
    for request,candidate,search in adapter.atomic_requests(trace,ident):
        strategy=adapter.decide(page,layout,request,candidate,search)
        plan=adapter.make_identity(row['lot'],row['ref'],page,ident,request,candidate,search)
        evidence=fingerprint([digest,request,candidate,search]); kind=(candidate or search or {}).get('reason','recovery_request')
        results.append(obligation(identity,kind,evidence,plan['bbox_normalized'],plan['word_indices'],'ANALYZE',strategy,dict(identity=plan,job_id=job['job_id'],iteration=1,output_digest=digest,request_sha256=fingerprint(request))))
    return results,digest


def queue_for(identity, items, priors):
    queued=[]
    for i in sorted(items,key=lambda i:(0 if i['proposal']=='LOCAL_OCR' else 1 if i['proposal']=='CHECK_LOCAL_INK' else 2,i['id'])):
        if i['status']!='OPEN' or i['proposal'] not in ('LOCAL_OCR','CHECK_LOCAL_INK','PROPOSE_GEOMETRY_BINDING'):
            continue
        candidate=dict(bbox=i['bbox'],word_indices=i['word_indices'])
        state,ids=historical.prior_class(candidate,identity,identity['source_digest'],identity['layout_revision'],identity['page_no'],priors)
        if state:
            i['proposal']=state; i['prior_receipts']=ids; continue
        matches=[entry for entry in queued if overlap(entry['bbox'],i['bbox']) or set(entry['words'])&set(i['word_indices'])]
        if matches:
            i['proposal']='DEFER_OVERLAP'; i['related_request']=matches[0]['id']; continue
        if len(queued)>=MAX_PER_PAGE:
            i['proposal']='DEFER_PAGE_BUDGET';continue
        entry=dict(id=fingerprint([identity['source_digest'],identity['page_no'],identity['layout_revision'],identity['rotation_ccw'],i['bbox']]),bbox=i['bbox'],words=i['word_indices'],strategy=i['proposal'],priority=0 if i['proposal']=='LOCAL_OCR' else 1 if i['proposal']=='CHECK_LOCAL_INK' else 2,execution_admissible=i['proposal'] in ('LOCAL_OCR','CHECK_LOCAL_INK'),obligation_id=i['id'],identity=identity,trace=i['trace'],publication='PROPOSAL_ONLY')
        queued.append(entry)
    return queued


def index_selected(priors, runs, targets):
    """For a pilot, verify only receipts of the exact source inventory.

    Receipt producers use literal hexadecimal digests in UTF-8 JSON. Parse
    them all to select by source; never execute a read on an unknown receipt.
    """
    counts=Counter()
    progress=current_operation()
    for path in historical.receipt_files(runs):
        data=path.read_bytes();counts['scanned_files']+=1
        if progress:progress.advance()
        # All existing producer schemas write lowercase ASCII SHA-256 values.
        if not any(d.encode() in data for d in targets):continue
        raw=json.loads(data);rows=list(historical.records(path,raw))
        if not rows:continue
        priors.executemany('INSERT INTO regions VALUES(?,?,?,?,?,?,?,?,?,?,?)',((str(path),k,x['source'],x['page'],x['layout'],json.dumps(x['words']),json.dumps(x['bbox']),x['raw'],x['receipt'],x['status'],x['family']) for k,x in enumerate(rows)))
        counts['indexed_files']+=1;counts['indexed_regions']+=len(rows)
    return dict(counts)

def require_completed_producers(live,geo,visual,replay,block=None):
    """Full journals require completed upstream work, including explicit HOLD rows."""
    for b in (block,) if block else BLOCKS:
        args=(b+'/%',)
        expected=live.execute('select count(*) from detail_projection where lot like ?',args).fetchone()[0]
        require(expected>0 and geo.execute('select count(*) from census where lot like ?',args).fetchone()[0]==expected,'geometry_census_scope_incomplete')
        v=visual.get(b) or visual.get(None)
        require(v is not None,'full_census_requires_visual_producer')
        row=v[0].execute("select value from meta where key='summary'").fetchone()
        require(row is not None,'visual_producer_not_complete')
        vs=json.loads(row[0]);require(vs['status']=='COMPLETE' and vs['processed']==vs['expected'] and v[0].execute('select count(*) from pages where lot like ?',args).fetchone()[0]==expected,'visual_producer_not_complete')
        rep=replay.get(b) or replay.get(None)
        require(rep is not None,'full_census_requires_replay_producer')
        count,pages=rep[0].execute('select count(*),coalesce(sum(pages),0) from documents').fetchone()
        require(count==rep[1]['documents'] and pages==rep[1]['pages'] and rep[0].execute('select coalesce(sum(pages),0) from documents where lot like ?',args).fetchone()[0]==expected,'replay_producer_not_complete')


def run(runs,out,revision,block=None,limit=None,visual_paths=(),replay_paths=()):
    with progress_operation(f'Coverage obligations | revision={revision} | {block or "both blocks"}') as progress:
        result=_run(runs,out,revision,block,limit,visual_paths,replay_paths,progress)
        status='partial' if result['processed']!=result['expected_pages'] else 'success'
        progress.finish(status=status,details=f"{result['processed']}/{result['expected_pages']} pages | queued={result['queued']} | zero OCR/canonical changes | output={out}")
        return result


def _run(runs,out,revision,block,limit,visual_paths,replay_paths,progress):
    progress.phase('Coverage obligations | verify Workspace and producer seals')
    runs=Path(runs).resolve();out=Path(out).resolve();diag=(runs/'diagnostics').resolve()
    require(out.is_relative_to(diag) and out.suffix=='.sqlite' and not out.is_symlink(),'diagnostic_output_required')
    out.parent.mkdir(parents=True,exist_ok=True)
    with ExitStack() as stack:
        def open_ro(path):return stack.enter_context(closing(ro(path)))
        live=open_ro(runs/'.workspace.sqlite'); geo=open_ro(runs/'.geometry-gaps.sqlite')
        require(int(live.execute("select value from metadata where key='revision'").fetchone()[0])==revision,'workspace_revision_changed')
        geo_meta=dict(geo.execute('select key,value from metadata'));require(int(geo_meta['revision'])==revision,'geometry_revision_changed')
        analysis_dbs={}; jobs={}; visual={}; replay={}
        for b in BLOCKS:
            slug=b.lower().replace(' ','-'); path=diag/'analyze-documents'/slug/'analysis.sqlite'
            if path.exists():
                db=open_ro(path); j=db.execute('select * from jobs where block=? order by updated desc limit 1',(b,)).fetchone()
                if j:analysis_dbs[b]=db;jobs[b]=dict(j)
        for path in visual_paths:
            db=open_ro(path); seal=json.loads(db.execute("select value from meta where key='seal'").fetchone()[0]);require(seal['revision']==revision,'visual_revision_changed');visual[seal['block']]=(db,seal)
        for path in replay_paths:
            db=open_ro(path); seal=json.loads(db.execute("select value from meta where key='identity'").fetchone()[0]);require(seal['revision']==revision,'replay_revision_changed');replay[seal['selection']]=(db,seal)
        if limit is None:require_completed_producers(live,geo,visual,replay,block)
        # Select a small matched producer pilot if journals were supplied. All pages remain the default.
        chosen=[]
        if limit and visual:
            for vb,(vdb,_) in visual.items():
                if vb and block and vb!=block:continue
                filt=' where lot like ?' if block else ''; va=(block+'/%',) if block else ()
                chosen.extend(tuple(x) for x in vdb.execute('select lot,ref from pages'+filt+' order by lot,ref limit ?',(*va,limit)))
            chosen=chosen[:limit]
        # Import historical read receipts once using the production verification logic. Never modify its operational index.
        progress.phase('Coverage obligations | index historical read receipts')
        receipt_path=out.with_suffix('.receipts.sqlite')
        priors=stack.enter_context(closing(sqlite3.connect(':memory:') if chosen else historical.initialize(receipt_path)));priors.row_factory=sqlite3.Row;priors.executescript(historical.DDL)
        if chosen:
            targets={unpack(live.execute('select payload from detail_projection where lot=? and ref=?',key).fetchone()[0])['page']['page_record'].get('source_digest') for key in chosen}
            hist=index_selected(priors,runs,{x for x in targets if x})
        else:hist=historical.refresh_receipts(priors,runs)
        logger.info("Coverage obligations | receipt index | %s",hist)
        progress.phase('Coverage obligations | seal inputs and open checkpoints')
        dst=stack.enter_context(closing(sqlite3.connect(out)))
        dst.executescript('CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);CREATE TABLE IF NOT EXISTS pages(lot TEXT,ref TEXT,status TEXT,detail_sha TEXT,payload BLOB,PRIMARY KEY(lot,ref));CREATE TABLE IF NOT EXISTS queue(id TEXT PRIMARY KEY,lot TEXT,ref TEXT,payload BLOB);')
        seals=dict(schema=SCHEMA,producer=policy_digest(),revision=revision,block=block,geometry=geo_meta,analysis={b:{k:j[k] for k in ('job_id','snapshot_revision','policy_sha')} for b,j in jobs.items()},visual=[s for _,s in visual.values()],replay=[s for _,s in replay.values()],historical_digest=fingerprint([tuple(r) for r in priors.execute('select source,page,layout,words,bbox,receipt,status from regions order by source,page,path,ordinal')]),selection=chosen,visual_watermark=[(b,db.execute('select count(*) from pages').fetchone()[0]) for b,(db,_) in visual.items()],replay_watermark=[(b,db.execute('select count(*) from documents').fetchone()[0]) for b,(db,_) in replay.items()])
        prior_seal=dst.execute("select value from meta where key='seal'").fetchone()
        if prior_seal:require(json.loads(prior_seal[0])==json.loads(json.dumps(seals)),'resume_input_seal_changed_new_output_required')
        else:dst.execute('insert into meta values(?,?)',('seal',json.dumps(seals)));dst.commit()
        scope=' where c.lot like ?' if block else ''; args=(block+'/%',) if block else ()
        expected=geo.execute('select count(*) from census c'+scope,args).fetchone()[0]
        census=dict(geo.execute('select status,count(*) from census c'+scope+' group by status',args))
        records=geo.execute('select c.*,p.page_sha,p.gaps from census c left join candidate_pages p using(lot,ref)'+scope+' order by case when p.gaps is not null then 0 when c.status like \'HOLD%\' then 1 else 2 end,c.lot,c.ref'+(' limit ?' if limit else ''),(*args,limit) if limit else args)
        if chosen:
            selected_sql='select c.*,p.page_sha,p.gaps from census c left join candidate_pages p using(lot,ref) where c.lot=? and c.ref=?'
            records=[geo.execute(selected_sql,key).fetchone() for key in chosen]
            require(all(records),'visual_page_not_in_geometry_census')
        progress.phase('Coverage obligations | restore checkpoints')
        counts=Counter();proposals=Counter();replay_cache={}; seen_requests=set(); physical_requests=defaultdict(list); done=set()
        for lot,ref,status,payload in dst.execute('select lot,ref,status,payload from pages'):
            progress.advance()
            existing=unpack(payload);done.add((lot,ref));counts[status]+=1;counts['obligations']+=len(existing['obligations']);counts['ready_input']+=existing['existing_state']=='READY';proposals.update(x['proposal'] for x in existing['obligations'])
        for qid,raw in dst.execute('select id,payload from queue'):
            entry=unpack(raw);seen_requests.add(qid);i=entry['identity'];physical_requests[(i['source_digest'],i['page_no'])].append(entry)
        progress.phase('Coverage obligations | reconcile page evidence',total=len(chosen) if chosen else min(expected,limit) if limit else expected)
        progress.advance(len(done))
        for r in records:
            lot,ref=r['lot'],r['ref']; b=lot.split('/')[0]
            if (lot,ref) in done:continue
            row=live.execute('select d.payload,p.doc from detail_projection d join pages p using(lot,ref) where d.lot=? and d.ref=?',(lot,ref)).fetchone();require(row is not None,'missing_workspace_page')
            raw=row['payload']; detailsha=sha256(raw).hexdigest();require(detailsha==r['detail_sha'],'geometry_detail_changed');detail=unpack(raw);page=detail['page'];identity=binding(lot,ref,page);items=[];notes=[]
            if r['page_sha']:
                require(r['page_sha']==identity['page_sha'],'geometry_page_changed')
                items.extend(geometry_items(identity,g) for g in json.loads(r['gaps']))
            if r['status'].startswith('HOLD'):notes.append(r['status'])
            db=analysis_dbs.get(b);j=jobs.get(b)
            if db:
                ar=db.execute('select * from pages where job_id=? and lot=? and ref=?',(j['job_id'],lot,ref)).fetchone()
                if ar and ar['iteration_count'] and ar['page_sha']==identity['page_sha']:
                    try: ai,dig=analyze_items(db,live,ar,j,page,identity);items.extend(ai);notes.append('ANALYZE_EXACT:'+dig)
                    except (ValueError,KeyError,TypeError) as exc:notes.append('ANALYZE_HOLD:'+str(exc)[:100])
                else:notes.append('ANALYZE_STALE_OR_UNAVAILABLE')
            else:notes.append('ANALYZE_UNAVAILABLE')
            v=visual.get(b) or visual.get(None)
            vr=v[0].execute('select * from pages where lot=? and ref=?',(lot,ref)).fetchone() if v else None
            if vr and vr['detail_sha']==detailsha:
                report=unpack(vr['payload']);items.extend(visual_items(identity,report));notes.append('VISUAL_'+report['status']);notes.extend(report.get('limits',[]))
            else:notes.append('VISUAL_UNAVAILABLE_OR_STALE')
            rep=replay.get(b) or replay.get(None);key=(lot,row['doc'])
            if rep:
                if key not in replay_cache:
                    rr=rep[0].execute('select status,receipt from documents where lot=? and doc=?',key).fetchone(); replay_cache.clear();replay_cache[key]=({x['ref']:x for x in unpack(rr['receipt']).get('receipts',[])} if rr and rr['status']=='REPLAYED' else {})
                receipt=replay_cache[key].get(ref)
                if receipt and receipt['baseline_detail_sha']==fingerprint(detail) and receipt['source_digest']==identity['source_digest'] and receipt['layout_revision']==identity['layout_revision']:
                    d=receipt['effective'];notes.append('REPLAY_EXACT')
                    if d['added_occurrences'] or d['removed_occurrences'] or d['semantic_changed_ids'] or d['gap_before']!=d['gap_after']:
                        items.append(obligation(identity,'parser_replay_difference',fingerprint(receipt),producer='REPLAY',action='PARSER_RECHECK',trace=dict(receipt_sha=fingerprint(receipt),effective=d)))
                else:notes.append('REPLAY_UNAVAILABLE_OR_STALE')
            else:notes.append('REPLAY_UNAVAILABLE')
            # Even no candidates/no gaps is indeterminate: independent coverage proof is absent.
            notes.append('NO_INDEPENDENT_COMPLETE_COVERAGE_PROOF')
            items.append(obligation(identity,'page_coverage_unattested',fingerprint([identity['page_sha'],'independent_complete_coverage_absent']),producer='COVERAGE_CONTRACT'))
            prior_rows=priors.execute('select * from regions where source=? and page=?',(identity['source_digest'],identity['page_no'])).fetchall()
            queue=queue_for(identity,items,prior_rows)
            for request in queue:
                physical_key=(identity['source_digest'],identity['page_no'])
                prior_alias=next((x for x in physical_requests[physical_key] if x['identity']['layout_revision']!=identity['layout_revision'] or x['identity']['rotation_ccw']!=identity['rotation_ccw'] or overlap(x['bbox'],request['bbox'])),None)
                if prior_alias:
                    target=next(x for x in items if x['id']==request['obligation_id'])
                    target['proposal']='DEFER_PHYSICAL_ALIAS'; target['related_request']=prior_alias['id']
                elif request['id'] not in seen_requests:
                    dst.execute('insert into queue values(?,?,?,?)',(request['id'],lot,ref,pack(request)));seen_requests.add(request['id']);physical_requests[physical_key].append(request)
            status='UNRESOLVED' if any(i['status']=='OPEN' for i in items) else 'INDETERMINATE'
            counts[status]+=1;proposals.update(i['proposal'] for i in items);counts['obligations']+=len(items);counts['ready_input']+=page['quality'].get('functional_state')=='READY'
            dst.execute('insert into pages values(?,?,?,?,?)',(lot,ref,status,detailsha,pack(dict(identity=identity,status=status,existing_state=page['quality'].get('functional_state'),recommended_state='NEEDS_REVIEW' if status=='UNRESOLVED' else 'INDETERMINATE',notes=notes,obligations=items,coverage_complete_claimed=False,publication='PROPOSAL_ONLY'))))
            progress.advance()
            progress.set_activity(f"unresolved={counts['UNRESOLVED']} indeterminate={counts['INDETERMINATE']} queued={len(seen_requests)}")
            if sum(counts[x] for x in ('UNRESOLVED','INDETERMINATE'))%50==0:dst.commit()
            require(int(live.execute("select value from metadata where key='revision'").fetchone()[0])==revision,'workspace_revision_changed')
        progress.phase('Coverage obligations | rank proposals and persist summary')
        ranked=sorted((unpack(x[0]) for x in dst.execute('select payload from queue')),key=lambda x:(x['priority'],x['id']))
        batch_plan=dict(max_regions=MAX_PER_BATCH,max_per_page=MAX_PER_PAGE,execution_admissible=sum(x['execution_admissible'] for x in ranked),next_batch=[x['id'] for x in ranked if x['execution_admissible']][:MAX_PER_BATCH],binding_proposals=sum(not x['execution_admissible'] for x in ranked),next_binding_batch=[x['id'] for x in ranked if not x['execution_admissible']][:MAX_PER_BATCH],execution='PROPOSAL_ONLY')
        dst.execute('insert or replace into meta values(?,?)',('batch_plan',json.dumps(batch_plan)))
        summary=dict(expected_pages=expected,processed=counts['UNRESOLVED']+counts['INDETERMINATE'],census=census,counts=dict(counts),proposals=dict(proposals),queued=len(seen_requests),historical_index=hist,new_ocr_calls=0,canonical_changes=0,coverage_complete_claimed=False)
        dst.execute('insert or replace into meta values(?,?)',('summary',json.dumps(summary)));dst.commit();return summary






def run_batch(runs, journal, *, execute=False, max_seconds=900, offset=0):
    with progress_operation(f'Coverage obligations | {"local proposal execution" if execute else "dry-run batch"} | offset={offset}') as progress:
        result=_run_batch(runs,journal,execute=execute,max_seconds=max_seconds,offset=offset,progress=progress)
        progress.finish(status='partial' if result['status']=='PARTIAL' else 'success',details=f"selected={result['selected']} groups={len(result['reports'])} | budget_deferred={result['budget_deferred']} | publication=none | report={result['report_path']}")
        return result


def _run_batch(runs, journal, *, execute, max_seconds, offset, progress):
    """Only the exact persisted next batch; adapter rechecks source, trace and prior reads.

    This is never called by the orchestration job. Explicit operator invocation
    of execute=True permits only local proposal OCR, never gap closure/publication.
    """
    runs=Path(runs).resolve(); journal=Path(journal).resolve()
    require(journal.is_relative_to((runs/'diagnostics').resolve()),'diagnostic_journal_required')
    require(0<max_seconds<=3600 and type(offset) is int and offset>=0,'batch_time_budget')
    with closing(ro(journal)) as db,closing(ro(runs/'.workspace.sqlite')) as live:
        seal=json.loads(db.execute("select value from meta where key='seal'").fetchone()[0]);summary=json.loads(db.execute("select value from meta where key='summary'").fetchone()[0]);plan=json.loads(db.execute("select value from meta where key='batch_plan'").fetchone()[0])
        require(seal['schema']==SCHEMA and seal['producer']==policy_digest() and int(live.execute("select value from metadata where key='revision'").fetchone()[0])==seal['revision'],'batch_revision_or_policy_changed')
        require(summary['processed']==summary['expected_pages'],'batch_requires_complete_obligation_census')
        ranked=sorted((unpack(x[0]) for x in db.execute('select payload from queue')),key=lambda x:(x['priority'],x['id']))
        eligible=[x['id'] for x in ranked if x['execution_admissible']]
        require(plan['next_batch']==eligible[:MAX_PER_BATCH],'batch_plan_mismatch')
        ids=eligible[offset:offset+MAX_PER_BATCH];require(len(ids)<=MAX_PER_BATCH and len(ids)==len(set(ids)),'batch_region_budget')
        groups=defaultdict(list)
        for rid in ids:
            record=db.execute('select lot,ref,payload from queue where id=?',(rid,)).fetchone();require(record is not None,'batch_region_missing');entry=unpack(record['payload']);i=entry['trace']['identity'];trace=entry['trace'];b=record['lot'].split('/')[0]
            require(entry['id']==rid and entry['execution_admissible'] and entry['strategy'] in ('LOCAL_OCR','CHECK_LOCAL_INK') and entry['identity']['frame']==FRAME and i['lot']==record['lot'] and i['ref']==record['ref'],'batch_region_invalid')
            require(rid==fingerprint([i['source_digest'],i['page_no'],i['layout_revision'],entry['identity']['rotation_ccw'],entry['bbox']]),'batch_region_identity_changed')
            groups[(b,trace['job_id'])].append(dict(lot=i['lot'],ref=i['ref'],roi_id=i['roi_id'],strategy=entry['strategy'],identity=i,output_digest=trace['output_digest'],request_sha256=trace['request_sha256']))
    progress.phase('Coverage obligations | revalidate selected regional requests',total=len(ids))
    reports=[]
    for (b,job),selection in groups.items():
        progress.set_activity(f'{b} | exact selected regions={len(selection)}')
        slug=b.lower().replace(' ','-'); trace=runs/'diagnostics'/'analyze-documents'/slug/'analysis.sqlite'
        report=adapter.run_bounded(runs/'.workspace.sqlite',runs,b,trace,job,max_new=len(selection),max_pages=len(selection),max_seconds=max_seconds/len(groups),execute=execute,selection=selection)
        if execute:adapter.write(adapter.output_root(runs,b)/f"coverage-batch-{report['workspace_revision']}-{report['checksum']}.json",report)
        reports.append(report)
        progress.advance(len(selection))
    deferred=sum(r['counts'].get('DEFER_BUDGET',0) for r in reports)
    result=dict(schema=SCHEMA,revision=seal['revision'],selected=len(ids),offset=offset,status='PARTIAL' if deferred else 'COMPLETE',budget_deferred=deferred,new_ocr_regions=sum(r['counts'].get('NEW_OCR',0) for r in reports),executed_local_proposal_reads=execute,publication='none',reports=reports)
    path=journal.with_name(f"{journal.stem}.batch-{offset}-{fingerprint(result)[:16]}.json")
    result['report_path']=str(path)
    adapter.write(path,result)
    return result
