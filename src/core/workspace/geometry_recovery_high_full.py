"""Full sealed high-confidence continuation; existing pilot policy and receipts immutable."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.documents.ocr_recovery_reader import CellReader, source_box
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.geometry_recovery import need,verify,seal,write,read_db,page_from,predecessor,proposal
from core.workspace.geometry_recovery_high import (SCHEMA as PILOT_SCHEMA,TRIAGE_SCHEMA,DECISION,FAMILIES,
                                                   policy as high_policy,high_task,context_check,GAP_SCHEMA,producer)
from core.workspace.expected_punch_gaps import snapshot_revision

SCHEMA='nursind.geometry_recovery.high_full.v1'
MAX_FRESH=146
LEGACY_FULL_POLICY='9ad8bfc60d0667ca6fc1cd76b09b40cf393b54132c59bb6dfae63097ab8acdfe'


def policy():
    return fingerprint([high_policy(),file_digest(Path(__file__)),SCHEMA])


def rows_for(triage,sha,revision):
    need(file_digest(triage)==sha,'triage_file_changed')
    data=verify(json.loads(Path(triage).read_bytes()))
    need(data['schema']==TRIAGE_SCHEMA and data['revision']==revision and data['provisional_candidates_not_verified'] is True,'triage_not_current')
    rows=[r for r in data['records'] if r['decision']==DECISION]
    need(0<len(rows)<=MAX_FRESH and len({(r['lot'],r['ref'],r['roi_id']) for r in rows})==len(rows),'strict_high_scope_invalid')
    return rows


def pilot_receipts(pilot,plan_sha,report_sha,triage_sha,revision):
    pilot=Path(pilot).resolve();plan_path=pilot/'plan.json';report_path=pilot/'report.json'
    need(file_digest(plan_path)==plan_sha and file_digest(report_path)==report_sha,'pilot_file_changed')
    plan=verify(json.loads(plan_path.read_bytes()));report=verify(json.loads(report_path.read_bytes()))
    need(plan['schema']==PILOT_SCHEMA and report['schema']==PILOT_SCHEMA and plan['workspace_revision']==report['workspace_revision']==revision
         and plan['triage_sha256']==triage_sha and plan['policy']==high_policy() and report['plan_sha256']==plan['checksum']
         and report['publication']=='none','pilot_policy_or_identity_changed')
    by_id={t['task_id']:t for t in plan['tasks']}
    need(len(by_id)==len(plan['tasks']) and len(by_id)<=30,'pilot_task_scope_invalid')
    by_region={}
    for entry in report['regions']:
        tid=entry['task_id'];need(tid in by_id and tid not in by_region,'pilot_report_task_invalid')
        task=by_id[tid];i=task['identity']
        path=pilot/'regions'/(tid+'.json')
        need(Path(entry['path']).as_posix()==f'regions/{tid}.json' and path.is_file() and not path.is_symlink(),'pilot_receipt_path_invalid')
        result=verify(json.loads(path.read_bytes()))
        need(result['schema']==PILOT_SCHEMA and result['task']==task and result['checksum']==entry['checksum']
             and result['status']==entry['status'] and fingerprint(i)==tid and i['policy']==high_policy()
             and i['triage_sha256']==triage_sha and i['triage_row_sha256']==fingerprint(task['triage_row'])
             and not task['prior_token_receipts'],'pilot_receipt_changed')
        by_region[tid]=dict(task=task,receipt_sha256=file_digest(path),receipt_checksum=result['checksum'],
                            relative_path=f'regions/{tid}.json',status=result['status'])
    # An attempted pilot without a durable checkpoint cannot be rerun implicitly.
    need(set(by_region)==set(by_id),'pilot_incomplete_no_implicit_retry')
    return by_region


def prior_bind(workspace,db,index,census,row,task):
    """Reuse exact sealed old pilot evidence; no geometry or historical reread."""
    i=task['identity'];lot,ref=row['lot'],row['ref']
    need(task['triage_row']==row and i['triage_row_sha256']==fingerprint(row)
         and i['roi_id']==row['roi_id'] and i['source_digest']==row['source_digest']
         and i['layout_revision']==row['layout_revision'] and i['page_sha']==row['effective_page_sha256']
         and i['bbox']==row['bbox'] and i['word_indices']==row['word_indices'],'prior_target_changed')
    page=page_from(db,lot,ref)
    need(fingerprint(page)==i['page_sha'] and predecessor(db,lot,ref)==i['predecessor'],'prior_predecessor_changed')
    raw=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    census_row=census.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    need(raw and census_row and raw[0]==i['page_sha'],'prior_cache_changed')
    gaps=json.loads(raw[1]);record=json.loads(census_row[0])
    need(record['effective_page_sha256']==i['page_sha'],'prior_census_changed')
    by_id={g['gap_id']:fingerprint(g) for g in gaps}
    need(all(by_id.get(x['gap_id'])==x['gap_sha256'] for x in task['geometry_gaps']),'prior_gap_changed')
    found=[x for x in record['candidates'] if x['candidate']==task['candidate'] and x['recovery']['roi_id']==row['roi_id']]
    need(len(found)==1 and not found[0]['recovery'].get('prior_token_receipts'),'prior_census_roi_changed')
    need(PDFSources(Path(workspace).resolve().parent/'sources').resolve(i['source_digest']) is not None,'prior_pdf_missing')


def order(tasks):
    """Round robin block and lot without conflating distinct physical occurrences."""
    buckets={}
    for task in sorted(tasks,key=lambda x:(x['identity']['lot'],x['identity']['ref'],x['identity']['bbox'][1],x['identity']['bbox'][0])):
        lot=task['identity']['lot'];buckets.setdefault(lot.split('/')[0],{}).setdefault(lot,[]).append(task)
    result=[]
    while buckets:
        for block in sorted(list(buckets)):
            groups=buckets[block];lot=next(iter(groups));queue=groups.pop(lot)
            result.append(queue.pop(0))
            if queue:groups[lot]=queue
            if not groups:del buckets[block]
    return result


def physical(task):
    i=task['identity']
    x0,y0,x1,y1=task['triage_row']['bbox_normalized']
    angle=i['rotation_ccw']
    box={0:(x0,y0,x1,y1),90:(1-y1,x0,1-y0,x1),180:(1-x1,1-y1,1-x0,1-y0),270:(y0,1-x1,y1,1-x0)}[angle]
    return (i['source_digest'],i['page_no']),box


def collisions(task,seen):
    key,box=physical(task)
    return any(min(b[2],box[2])>max(b[0],box[0]) and min(b[3],box[3])>max(b[1],box[1]) for b in seen.get(key,[]))


def remember(task,seen):
    key,box=physical(task);seen.setdefault(key,[]).append(box)


def current_context(db,index,census,revision,historical_revision):
    if historical_revision==revision:
        return context_check(db,index,census,revision),dict(from_revision=revision,to_revision=revision,changes=[],changed_lots=[])
    need(0<historical_revision<revision and snapshot_revision(db)==revision,'workspace_revision_changed')
    md=dict(index.execute('SELECT key,value FROM metadata'))
    cm=json.loads(census.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
    need(md.get('schema')==GAP_SCHEMA and md.get('producer')==producer() and md.get('revision')==str(revision),'current_geometry_cache_stale')
    need(cm['revision']==historical_revision and census.execute('SELECT count(*) FROM page_results').fetchone()[0]==cm['total'],'historical_census_stale_or_partial')
    rows=[list(r) for r in db.execute('SELECT revision,action,lot,source_id,detail,at FROM changes WHERE revision>? AND revision<=? ORDER BY revision',(historical_revision,revision))]
    # A narrowly supported rebind: only a complete manual-evidence journal,
    # expressly excluding every changed lot, never assume source-only changes
    # are harmless in the affected document. Unknown actions HOLD all.
    need(len(rows)==revision-historical_revision and all(r[0]==historical_revision+n+1 and r[1]=='manual_evidence' and r[2] for n,r in enumerate(rows)),'historical_rebind_unknown_change')
    witness=dict(from_revision=historical_revision,to_revision=revision,changes=rows,changed_lots=sorted({r[2] for r in rows}))
    return md['identity'],witness


def build(workspace,cache,census,triage,triage_sha,pilot,pilot_plan_sha,pilot_report_sha,revision,*,max_fresh=MAX_FRESH,historical_revision=None):
    need(type(max_fresh) is int and 1<=max_fresh<=MAX_FRESH,'invalid_full_high_budget')
    historical_revision=revision if historical_revision is None else historical_revision
    rows=rows_for(triage,triage_sha,historical_revision)
    receipts=pilot_receipts(pilot,pilot_plan_sha,pilot_report_sha,triage_sha,historical_revision)
    by_row={v['task']['identity']['triage_row_sha256']:v for v in receipts.values()}
    need(len(by_row)==len(receipts) and set(by_row)<={fingerprint(r) for r in rows},'pilot_not_in_strict_cohort')
    tasks=[];reused=[];holds=[];start=monotonic()
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
        db.execute('BEGIN')
        cache_id,rebind=current_context(db,index,history,revision,historical_revision)
        for row in rows:
            if row['lot'] in rebind['changed_lots']:
                holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state='HOLD_CHANGED_LOT'))
                continue
            existing=by_row.get(fingerprint(row))
            if existing:
                prior_bind(workspace,db,index,history,row,existing['task'])
                reused.append(existing);continue
            if row['family'] not in FAMILIES:
                holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state='HOLD_TRIAGE_FAMILY'));continue
            try:task=high_task(workspace,db,index,history,row,triage_sha)
            except (ValueError,TypeError,KeyError,OSError) as exc:
                holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state='HOLD_EXACT_INPUT',reason=str(exc)[:180]));continue
            if task['state']=='queued':tasks.append(task)
            else:holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state=task['state']))
    # Avoid double-reading exactly the same physical cell across duplicate PDFs/
    # refs; same page with different non-overlapping regions remains eligible.
    seen={}
    for prior in reused:remember(prior['task'],seen)
    selected=[]
    for task in order(tasks):
        i=task['identity']
        if collisions(task,seen):
            holds.append(dict(lot=i['lot'],ref=i['ref'],roi_id=i['roi_id'],state='HOLD_DUPLICATE_OR_OVERLAPPING_PHYSICAL_REGION'))
            continue
        if len(selected)>=max_fresh:
            holds.append(dict(lot=i['lot'],ref=i['ref'],roi_id=i['roi_id'],state='HOLD_BUDGET'))
            continue
        selected.append(task);remember(task,seen)
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_plan')
    counts=Counter(x['state'] for x in holds);counts['prior_reused']=len(reused);counts['new_queued']=len(selected)
    need(len(rows)==len(reused)+len(selected)+len(holds),'full_high_scope_count_mismatch')
    result=seal(dict(schema=SCHEMA,workspace_revision=revision,historical_revision=historical_revision,rebind=rebind,cache_identity=cache_id,policy=policy(),triage_sha256=triage_sha,
            pilot_plan_sha256=pilot_plan_sha,pilot_report_sha256=pilot_report_sha,max_fresh=max_fresh,scope_count=len(rows),
            counts=dict(counts),prior_receipts=reused,tasks=selected,holds=holds,
            blocks=dict(Counter(t['identity']['lot'].split('/')[0] for t in selected))))
    print(f'High full plan: {len(selected)} new / {len(reused)} existing / {len(holds)} HOLD in {monotonic()-start:.1f}s',flush=True)
    return result


def install_plan(path,new,*,allow_rebind=False):
    """Preserve old exact task receipts when only a later revision rebinds."""
    path=Path(path);verify(new)
    if not path.exists():write(path,new);return
    old=verify(json.loads(path.read_bytes()))
    if old==new:return
    need(allow_rebind,'different_plan_use_new_output')
    for key in ('schema','triage_sha256','pilot_plan_sha256','pilot_report_sha256','historical_revision','max_fresh','scope_count'):
        need(old.get(key)==new.get(key),'rebind_plan_scope_changed')
    migration=old.get('policy')==LEGACY_FULL_POLICY and new.get('policy')==policy()
    need(old.get('policy')==new.get('policy') or migration,'rebind_plan_policy_changed')
    same_revision_migration=(migration and old['workspace_revision']==new['workspace_revision']
        and old['cache_identity']==new['cache_identity'] and old['tasks']==new['tasks']
        and old['prior_receipts']==new['prior_receipts'] and old['holds']==new['holds'])
    need(old['workspace_revision']<new['workspace_revision'] or same_revision_migration,'rebind_plan_revision_not_advanced')
    previous={t['task_id']:t for t in old['tasks']}
    # A rebind may remove affected-lot tasks, never introduce a new target or
    # overwrite an old checkpoint with a different task. All retained IDs exact.
    need(all(previous.get(t['task_id'])==t for t in new['tasks']),'rebind_plan_new_or_changed_task')
    old_prior={r['task']['task_id']:r for r in old['prior_receipts']}
    need(all(old_prior.get(r['task']['task_id'])==r for r in new['prior_receipts']),'rebind_prior_changed')
    archive=path.parent/'plan-history'/f"{old['workspace_revision']}-{old['checksum']}.json"
    if archive.exists():need(verify(json.loads(archive.read_bytes()))==old,'rebind_archive_changed')
    else:write(archive,old)
    report=path.parent/'report.json'
    if report.exists():
        prior_report=verify(json.loads(report.read_bytes()))
        if prior_report.get('plan_sha256')==old['checksum']:
            archived_report=archive.with_name(archive.stem+'-report.json')
            if archived_report.exists():need(verify(json.loads(archived_report.read_bytes()))==prior_report,'rebind_report_archive_changed')
            else:write(archived_report,prior_report)
    write(path,new)


def execute(workspace,cache,census,triage,triage_sha,pilot,pilot_plan_sha,pilot_report_sha,plan,out,*,reader=None):
    verify(plan)
    revision=plan['workspace_revision']
    need(plan['schema']==SCHEMA and plan['policy']==policy() and plan['triage_sha256']==triage_sha
         and plan['pilot_plan_sha256']==pilot_plan_sha and plan['pilot_report_sha256']==pilot_report_sha,'full_high_plan_policy_changed')
    historical_revision=plan['historical_revision']
    rows=rows_for(triage,triage_sha,historical_revision)
    allowed={(r['lot'],r['ref'],r['roi_id']):r for r in rows}
    previous=pilot_receipts(pilot,pilot_plan_sha,pilot_report_sha,triage_sha,historical_revision)
    admissible_previous={key:value for key,value in previous.items() if value['task']['identity']['lot'] not in plan['rebind']['changed_lots']}
    need({r['task']['task_id']:r for r in plan['prior_receipts']}==admissible_previous,'prior_receipts_not_exact')
    need(type(plan['max_fresh']) is int and 1<=plan['max_fresh']<=MAX_FRESH and len(plan['tasks'])<=plan['max_fresh'],'full_high_budget_exceeded')
    def key(task):
        i=task['identity'];return (i['lot'],i['ref'],i['roi_id'])
    task_keys=[key(t) for t in plan['tasks']]
    prior_keys=[key(r['task']) for r in plan['prior_receipts']]
    held_keys=[(r['lot'],r['ref'],r['roi_id']) for r in plan['holds']]
    keys=task_keys+prior_keys+held_keys
    need(len(keys)==len(set(keys))==len(rows) and set(keys)==set(allowed),'full_high_scope_changed')
    seen={}
    for r in plan['prior_receipts']:remember(r['task'],seen)
    for task in plan['tasks']:
        need(task['identity']['lot'] not in plan['rebind']['changed_lots'],'changed_lot_task_forbidden')
        need(task['triage_row']==allowed[key(task)] and task['state']=='queued' and not collisions(task,seen),'full_high_task_scope_or_overlap')
        remember(task,seen)
    start=monotonic();read_seconds=0.;out=Path(out).resolve()
    store=PDFSources(Path(workspace).resolve().parent/'sources');reader=reader or CellReader()
    counts=Counter();results=[]
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
        db.execute('BEGIN')
        current_id,rebind=current_context(db,index,history,revision,historical_revision)
        need(current_id==plan['cache_identity'] and rebind==plan['rebind'],'full_high_cache_or_rebind_changed')
        for r in plan['prior_receipts']:
            task=r['task'];prior_bind(workspace,db,index,history,allowed[key(task)],task)
    with run_lease(out/'high-full.lock'):
        for task in plan['tasks']:
            i=task['identity'];tid=task['task_id'];path=out/'regions'/(tid+'.json')
            with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
                db.execute('BEGIN')
                need(snapshot_revision(db)==revision,'workspace_changed')
                page=page_from(db,i['lot'],i['ref'])
                need(fingerprint(page)==i['page_sha'] and predecessor(db,i['lot'],i['ref'])==i['predecessor'],'full_high_predecessor_changed')
                if not path.exists():
                    canonical=high_task(workspace,db,index,history,allowed[key(task)],triage_sha)
                    need(canonical==task,'full_high_task_not_canonical')
            pdf=store.resolve(i['source_digest'])
            if pdf is None:
                counts['HOLD_PDF']+=1;continue
            if path.exists():
                result=verify(json.loads(path.read_bytes()))
                need(result['schema']==PILOT_SCHEMA and result['task']==task and fingerprint(i)==tid and i['policy']==high_policy(),'full_high_checkpoint_changed')
                counts['reused_checkpoint']+=1
            else:
                counts['new_reads']+=1;started=monotonic()
                try:
                    import pymupdf
                    layout=page['integration_context']['spatial_context']
                    need(fingerprint(layout)==i['layout_revision'] and layout.get('rotation_ccw')==i['rotation_ccw'],'full_high_layout_changed')
                    with pymupdf.open(pdf) as doc:
                        need(1<=i['page_no']<=len(doc),'full_high_page_number')
                        source_box(layout,doc[i['page_no']-1],i['bbox'])
                        readings=reader(doc[i['page_no']-1],layout,i['bbox'])
                    need(store.resolve(i['source_digest'])==pdf,'full_high_pdf_changed')
                    result=seal(dict(schema=PILOT_SCHEMA,task=task,readings=readings,status='proposal',proposal=proposal(task,readings)))
                except (ValueError,OSError,RuntimeError,ImportError) as exc:
                    result=seal(dict(schema=PILOT_SCHEMA,task=task,readings=[],status='HOLD_READ_FAILED',error=type(exc).__name__))
                read_seconds+=monotonic()-started
                with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_read')
                write(path,result)
            counts[result['status']]+=1
            results.append(dict(task_id=tid,path=str(path.relative_to(out)),checksum=result['checksum'],status=result['status']))
        with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_run')
        counts['prior_reused']=len(admissible_previous)
        report=seal(dict(schema=SCHEMA,workspace_revision=revision,historical_revision=historical_revision,rebind=plan['rebind'],plan_sha256=plan['checksum'],counts=dict(counts),
                         regions=results,prior_regions=plan['prior_receipts'],publication='none',seconds=round(monotonic()-start,3),
                         new_read_seconds=round(read_seconds,3),seconds_per_new_read=round(read_seconds/counts['new_reads'],3) if counts['new_reads'] else None))
        write(out/'report.json',report)
    return report
