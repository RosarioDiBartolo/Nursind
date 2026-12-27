"""Bounded low-confidence subset rebind, preserving old default ROI policy."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.documents.ocr_recovery_reader import CellReader,source_box
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest,fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.expected_punch_gaps import snapshot_revision
from core.workspace.geometry_recovery import (SCHEMA as DEFAULT_SCHEMA,need,verify,seal,write,read_db,page_from,
                                              predecessor,region_tasks,historical_index,historical_read,proposal,policy as default_policy)
from core.workspace.geometry_recovery_high_full import current_context,rows_for,collisions,remember,order

SCHEMA='nursind.geometry_recovery.default_subset.v1'
PREFILTER_SCHEMA='nursind.geometry_recovery.prefilter.v1'
MAX_FRESH=30
MAX_HISTORICAL=247


def policy():
    return fingerprint([default_policy(),file_digest(Path(__file__)),SCHEMA])


def selection(path,sha,revision,historical_revision):
    need(file_digest(path)==sha,'prefilter_seal_mismatch')
    data=verify(json.loads(Path(path).read_bytes()))
    need(data['schema']==PREFILTER_SCHEMA and data['historical_revision']==historical_revision
         and data['current_revision']<=revision,'prefilter_revision_mismatch')
    pages=data['pages']
    need(0<len(pages)<=100 and len({(x[0],x[1]) for x in pages})==len(pages)
         and all(isinstance(x,list) and len(x)==3 and type(x[2]) is int and x[2]>0 for x in pages),'invalid_prefilter_scope')
    return data


def high_seen(triage,sha,historical_revision):
    seen={}
    for row in rows_for(triage,sha,historical_revision):
        number=int(row['ref'].rsplit('#p',1)[1])
        task=dict(identity=dict(source_digest=row['source_digest'],page_no=number,rotation_ccw=row['rotation_ccw']),
                  triage_row=row)
        remember(task,seen)
    return seen


def physical_task(task,page):
    i=task['identity'];geom=page['geometry'];raw=i['bbox']
    coords=[v/geom['width' if n%2==0 else 'height'] for n,v in enumerate(raw)]
    return dict(task,triage_row=dict(bbox_normalized=coords))


def build(workspace,cache,census,prefilter,prefilter_sha,triage,triage_sha,revision,historical_revision,*,max_fresh=MAX_FRESH,max_historical=MAX_HISTORICAL):
    need(type(max_fresh) is int and 1<=max_fresh<=MAX_FRESH and type(max_historical) is int and 0<=max_historical<=MAX_HISTORICAL,'subset_budget_invalid')
    data=selection(prefilter,prefilter_sha,revision,historical_revision)
    seen=high_seen(triage,triage_sha,historical_revision)
    tasks=[];holds=[];counts=Counter();started=monotonic()
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
        db.execute('BEGIN')
        cache_id,rebind=current_context(db,index,history,revision,historical_revision)
        for lot,ref,_ in data['pages']:
            if lot in rebind['changed_lots']:
                holds.append(dict(lot=lot,ref=ref,state='HOLD_CHANGED_LOT'));continue
            raw=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            old=history.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            need(raw and old,'subset_candidate_missing')
            page=page_from(db,lot,ref);record=json.loads(old[0])
            need(fingerprint(page)==raw[0]==record.get('effective_page_sha256'),'subset_frozen_page_changed')
            current=region_tasks(lot,page,json.loads(raw[1]),record,predecessor(db,lot,ref))
            for task in current:
                if task['state'] not in ('queued','reuse_historical'):
                    holds.append(dict(lot=lot,ref=ref,task_id=task['task_id'],state=task['state']));continue
                t=physical_task(task,page)
                if collisions(t,seen):
                    holds.append(dict(lot=lot,ref=ref,task_id=task['task_id'],state='HOLD_OVERLAP_HIGH_OR_PRIOR_REGION'));continue
                tasks.append(t)
    selected=[]
    # Prefer already-read historical evidence, then deterministic fresh round-robin.
    for state,limit in (('reuse_historical',max_historical),('queued',max_fresh)):
        count=0
        for task in order([t for t in tasks if t['state']==state]):
            i=task['identity']
            if collisions(task,seen):
                holds.append(dict(lot=i['lot'],ref=i['ref'],task_id=task['task_id'],state='HOLD_OVERLAP_HIGH_OR_PRIOR_REGION'));continue
            if count>=limit:
                holds.append(dict(lot=i['lot'],ref=i['ref'],task_id=task['task_id'],state='HOLD_BUDGET'));continue
            selected.append(task);remember(task,seen);count+=1
    # Keep wrapper scheduling proof separate; actual task stays byte-identical.
    entries=[dict(task={k:v for k,v in t.items() if k!='triage_row'},physical=t['triage_row']) for t in selected]
    counts.update(h['state'] for h in holds);counts.update(e['task']['state'] for e in entries)
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_subset_plan')
    result=seal(dict(schema=SCHEMA,workspace_revision=revision,historical_revision=historical_revision,cache_identity=cache_id,rebind=rebind,
        policy=policy(),prefilter_sha256=prefilter_sha,triage_sha256=triage_sha,max_fresh=max_fresh,max_historical=max_historical,
        counts=dict(counts),pages=len(data['pages']),entries=entries,holds=holds,blocks=dict(Counter(e['task']['identity']['lot'].split('/')[0] for e in entries))))
    print(f'Default subset plan: {counts["queued"]} fresh, {counts["reuse_historical"]} previous, {len(holds)} HOLD in {monotonic()-started:.1f}s',flush=True)
    return result


def install_plan(path,new,*,allow_rebind=False):
    path=Path(path);verify(new)
    if not path.exists():write(path,new);return
    old=verify(json.loads(path.read_bytes()))
    if old==new:return
    need(allow_rebind and old['workspace_revision']<new['workspace_revision'],'subset_plan_changed')
    for key in ('schema','policy','prefilter_sha256','triage_sha256','historical_revision','max_fresh','max_historical'):
        need(old[key]==new[key],'subset_rebind_scope_changed')
    old_entries={e['task']['task_id']:e for e in old['entries']}
    need(all(old_entries.get(e['task']['task_id'])==e for e in new['entries']),'subset_rebind_new_or_changed_task')
    archive=path.parent/'plan-history'/f"{old['workspace_revision']}-{old['checksum']}.json"
    if archive.exists():need(verify(json.loads(archive.read_bytes()))==old,'subset_archive_changed')
    else:write(archive,old)
    report=path.parent/'report.json'
    if report.exists():
        r=verify(json.loads(report.read_bytes()))
        if r.get('plan_sha256')==old['checksum']:
            archived=archive.with_name(archive.stem+'-report.json')
            if archived.exists():need(verify(json.loads(archived.read_bytes()))==r,'subset_report_archive_changed')
            else:write(archived,r)
    write(path,new)


def execute(workspace,cache,census,prefilter,prefilter_sha,triage,triage_sha,plan,out,*,history_paths=(),reader=None):
    verify(plan)
    need(plan['schema']==SCHEMA and plan['policy']==policy(),'subset_policy_changed')
    rev=plan['workspace_revision'];hist=plan['historical_revision']
    need(build(workspace,cache,census,prefilter,prefilter_sha,triage,triage_sha,rev,hist,
               max_fresh=plan['max_fresh'],max_historical=plan['max_historical'])==plan,'subset_plan_not_canonical')
    out=Path(out).resolve();store=PDFSources(Path(workspace).resolve().parent/'sources');reader=reader or CellReader()
    start=monotonic();read_seconds=0.;counts=Counter();results=[]
    claims={r['checkpoint_sha256'] for e in plan['entries'] if e['task']['state']=='reuse_historical'
            and not (out/'regions'/(e['task']['task_id']+'.json')).exists() for r in e['task']['prior_token_receipts']}
    historical=historical_index(history_paths,claims)
    with run_lease(out/'subset.lock'):
        for entry in plan['entries']:
            task=entry['task'];i=task['identity'];tid=task['task_id'];path=out/'regions'/(tid+'.json')
            with closing(read_db(workspace)) as db:
                db.execute('BEGIN');need(snapshot_revision(db)==rev,'workspace_changed')
                page=page_from(db,i['lot'],i['ref'])
                need(fingerprint(page)==i['page_sha'] and predecessor(db,i['lot'],i['ref'])==i['predecessor'],'subset_predecessor_changed')
            pdf=store.resolve(i['source_digest'])
            if pdf is None:
                counts['HOLD_PDF']+=1;continue
            if path.exists():
                result=verify(json.loads(path.read_bytes()))
                need(result['schema']==DEFAULT_SCHEMA and result['task']==task and fingerprint(i)==tid and i['policy']==default_policy(),'subset_checkpoint_changed')
                counts['reused_checkpoint']+=1
            elif task['state']=='reuse_historical':
                readings,witness=historical_read(task,historical)
                if readings is None:
                    counts['HOLD_HISTORICAL_RECEIPT_MISSING']+=1;continue
                result=seal(dict(schema=DEFAULT_SCHEMA,task=task,readings=readings,historical=witness,status='historical_evidence',proposal=proposal(task,readings)))
                write(path,result);counts['reused_historical']+=1
            else:
                counts['new_reads']+=1;started=monotonic()
                try:
                    import pymupdf
                    layout=page['integration_context']['spatial_context']
                    need(fingerprint(layout)==i['layout_revision'] and layout.get('rotation_ccw')==i['rotation_ccw'],'subset_layout_changed')
                    with pymupdf.open(pdf) as doc:
                        need(1<=i['page_no']<=len(doc),'subset_page_number')
                        source_box(layout,doc[i['page_no']-1],i['bbox'])
                        readings=reader(doc[i['page_no']-1],layout,i['bbox'])
                    need(store.resolve(i['source_digest'])==pdf,'subset_pdf_changed')
                    result=seal(dict(schema=DEFAULT_SCHEMA,task=task,readings=readings,historical=None,status='proposal',proposal=proposal(task,readings)))
                except (ValueError,OSError,RuntimeError,ImportError) as exc:
                    result=seal(dict(schema=DEFAULT_SCHEMA,task=task,readings=[],status='HOLD_READ_FAILED',error=type(exc).__name__))
                read_seconds+=monotonic()-started
                with closing(read_db(workspace)) as db:need(snapshot_revision(db)==rev,'workspace_changed_during_read')
                write(path,result)
            counts[result['status']]+=1
            results.append(dict(task_id=tid,path=str(path.relative_to(out)),checksum=result['checksum'],status=result['status']))
        with closing(read_db(workspace)) as db:need(snapshot_revision(db)==rev,'workspace_changed_during_run')
        report=seal(dict(schema=SCHEMA,workspace_revision=rev,historical_revision=hist,rebind=plan['rebind'],plan_sha256=plan['checksum'],
            counts=dict(counts),regions=results,publication='none',seconds=round(monotonic()-start,3),new_read_seconds=round(read_seconds,3),
            seconds_per_new_read=round(read_seconds/counts['new_reads'],3) if counts['new_reads'] else None))
        write(out/'report.json',report)
    return report
