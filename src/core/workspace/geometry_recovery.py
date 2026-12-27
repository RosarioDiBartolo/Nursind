"""Bounded local geometry ROI evidence. No parser, Workspace or Extract writes."""
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import date
from functools import lru_cache
import json
from math import isfinite
import re
from pathlib import Path
import sqlite3
import zlib
from time import monotonic

from core.documents import ocr_recovery_policy, ocr_recovery_reader
from core.documents.ocr_recovery import policy_identity
from core.documents.ocr_recovery_reader import CellReader, source_box
from core.documents.pdf_sources import PDFSources
from core.drive.fs_utils import atomic_output
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.expected_punch_gaps import SCHEMA as GAP_SCHEMA, producer, snapshot_revision
from core.workspace.recovery_plan import classify, contains, union, plan_page

SCHEMA='nursind.geometry_recovery.v1'
MAX_READS=100


def need(ok,reason):
    if not ok:raise ValueError(reason)


def read_db(path):
    return sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)


def seal(value):
    return {**value,'checksum':fingerprint(value)}


def verify(value):
    need(value.get('checksum')==fingerprint({k:v for k,v in value.items() if k!='checksum'}),'receipt_checksum_mismatch')
    return value


def write(path,value):
    with atomic_output(path,encoding='utf-8') as stream:json.dump(value,stream,ensure_ascii=False,indent=2,allow_nan=False)


@lru_cache(maxsize=1)
def policy():
    return fingerprint([file_digest(Path(__file__)),file_digest(Path(ocr_recovery_policy.__file__)),file_digest(Path(ocr_recovery_reader.__file__)),policy_identity()])


def page_from(db,lot,ref):
    row=db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    need(row is not None,'page_missing')
    page=json.loads(zlib.decompress(row[0]))['page']
    need(page['page_ref']==ref,'page_ref_mismatch')
    return page


def predecessor(db,lot,ref):
    row=db.execute('SELECT doc,payload FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    need(row is not None,'parsed_predecessor_missing')
    doc,raw=row
    page=json.loads(raw)
    for table,key in (('parsed_entities','entities'),('parsed_gaps','gaps')):
        page[key]=[json.loads(r[0]) for r in db.execute(f'SELECT payload FROM {table} WHERE lot=? AND ref=? ORDER BY ordinal',(lot,ref))]
    manifest=db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()
    need(manifest is not None,'lot_manifest_missing')
    sources=[list(r) for r in db.execute('SELECT rowid,* FROM sources WHERE lot=? AND ref=? ORDER BY rowid',(lot,ref))]
    ready=[list(r) for r in db.execute('SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id',(lot,ref))]
    return dict(document=doc,parsed_sha256=fingerprint(page),sources_sha256=fingerprint(sources),
                ready_sha256=fingerprint(ready),lot_manifest_sha256=fingerprint(json.loads(manifest[0])))


LIMITATION=re.compile(r'physical.clipping|degraded.raster|unreadable.source|partial.unreadable|low.contrast|dense.residual|text.like.ink.at.page.edge|clipped.page|page.truncated|unreadable.page|scan.degraded|unreadable|illeggibil|tagliat[oa]|degradat[oa]',re.I)


def page_eligibility(page,census):
    quality=page.get('quality') or {};record=page.get('page_record') or {}
    state=quality.get('functional_state') or record.get('quality_state')
    if state not in ('READY','REVIEW_REQUIRED') or census.get('state') in ('CLOSED_WITH_LIMITATIONS','BLOCKED','EXCLUDED'):
        return 'HOLD_PAGE_STATE'
    details=page.get('diagnostics') or {};signals=details.get('signals') or {}
    if signals.get('native_text') is True:return 'HOLD_NATIVE'
    manual=quality.get('manual_classification') or {}
    if manual.get('status')=='active' and manual.get('state') in ('CLOSED_WITH_LIMITATIONS','EXCLUDED','NON_ATTENDANCE','BLOCKED'):
        return 'HOLD_PAGE_STATE'
    # Only structured quality/readability evidence, not the document's text.
    evidence=[record.get('quality_reasons'),details.get('geometry_issues'),
              [g.get('reason') for g in page.get('gaps',[])],
              {k:v for k,v in signals.items() if v is True and LIMITATION.search(k)},
              manual.get('reason') if manual.get('status')=='active' else None]
    if LIMITATION.search(json.dumps(evidence,ensure_ascii=False)):
        return 'HOLD_SOURCE_LIMITATION'
    return None


def region_tasks(lot,page,gaps,census,prior_page=None):
    context=page['integration_context'];source=context['page'];layout=context['spatial_context'];geom=page['geometry']
    ref=page['page_ref'];rev=geom['layout_revision'];digest=source['source_digest'];page_sha=fingerprint(page)
    try:page_no=int(source['page_no'])
    except (ValueError,TypeError,KeyError):raise ValueError('invalid_page_number') from None
    need(page_no>0 and (layout.get('page_no') is None or int(layout['page_no'])==page_no),'page_number_mismatch')
    page_hold=page_eligibility(page,census)
    need(fingerprint(layout)==rev and not source.get('source_mismatch'),'frozen_layout_mismatch')
    words={w['word_index']:w for w in layout.get('words',[])}
    # Reject an apparently unit-normalized confidence field; no auto rescaling.
    scale_observed=any(type(w.get('confidence')) in (int,float) and 1<w['confidence']<=100 for w in words.values())

    plan=plan_page(page,geometry_gaps=gaps,all_low_tokens=True)
    records={tuple(i['candidate']['word_indices']):i for i in census.get('candidates',[])}
    tasks={}
    for gap in gaps:
        evidence=gap['geometry_evidence'];candidate=evidence['candidate'];d=evidence['disposition']
        ids=candidate['word_indices'];coords=union(gap['anchor']['boxes'])
        need(evidence['effective_page_sha256']==page_sha and evidence['source_digest']==digest and evidence['layout_revision']==rev,'candidate_identity_mismatch')
        need(evidence['schema']==GAP_SCHEMA and gap['anchor']['layout_revision']==rev and list(gap['anchor']['word_indices'])==ids and coords,'candidate_box_mismatch')
        raw=candidate['bbox'];need(coords==[v/layout['width' if n%2==0 else 'height'] for n,v in enumerate(raw)],'candidate_region_mismatch')
        selected=[words[i] for i in ids]
        need(all(w.get('line_id')==candidate['line_id'] for w in selected) and ids and len(ids)==len(set(ids)),'candidate_word_mismatch')
        canonical=[min(w['x0'] for w in selected),min(w['y0'] for w in selected),max(w['x1'] for w in selected),max(w['y1'] for w in selected)]
        need(canonical==raw,'candidate_geometry_mismatch')
        prior=records.get(tuple(ids),{}).get('recovery',{}).get('prior_token_receipts',[])
        status='queued'
        # Our OCR confidence is percentage points (RapidOCR score *100).
        # Native/unknown and out-of-range values are not low-confidence OCR.
        scores=[w.get('confidence') for w in selected]
        valid_scores=all(type(score) in (float,int) and isfinite(score) and 0<=score<=100 for score in scores)
        confidence=candidate.get('confidence')
        score_ok=scale_observed and valid_scores and type(confidence) in (float,int) and confidence==min(scores) and confidence<ocr_recovery_policy.LOW_CONFIDENCE
        existing_ids=set(d.get('existing_gap_ids') or [])
        exact_correlated=any(g['gap_id'] in existing_ids and g.get('type')=='ocr_quality' and g.get('status') in ('OPEN','CONFLICTING')
                              and g.get('anchor',{}).get('layout_revision')==rev and union(g['anchor'].get('boxes',[]))==coords
                              and set(g['anchor'].get('word_indices',[]))==set(ids) for g in page.get('gaps',[]))
        strong=(d.get('priority')=='HIGH' and d.get('disposition')=='UNRESOLVED_NEW_CANDIDATE') or exact_correlated
        raw_text=candidate['text']
        if page_hold:status=page_hold
        elif classify(gap)[1]!='reread_region' or d.get('covered'):status='HOLD_SEMANTIC'
        elif not score_ok:status='HOLD_CONFIDENCE'
        elif not strong:status='HOLD_WEAK_GEOMETRY'
        elif sum(ch.isdigit() for ch in raw_text)<2 and not ocr_recovery_policy.glyph_clock(raw_text):status='HOLD_NONCLOCK_SHAPE'
        elif any(layout.get(k) not in (None,0,False) or geom.get(k) not in (None,0,False) for k in ('deskew','deskew_angle','deskew_degrees')):status='HOLD_TRANSFORM'
        elif geom.get('rotation_ccw') not in (0,90,180,270) or layout.get('rotation_ccw')!=geom['rotation_ccw']:status='HOLD_ROTATION'
        elif not candidate.get('possible_direction') in ('E','U') or not candidate.get('date'):status='HOLD_ASSOCIATION'
        else:
            try:date.fromisoformat(candidate['date'])
            except (TypeError,ValueError):status='HOLD_ASSOCIATION'
        # Cropped cell, not a row: refuse a box overlapping distinct adjacent tokens.
        def overlaps(w):return min(w['x1'],raw[2])>max(w['x0'],raw[0]) and min(w['y1'],raw[3])>max(w['y0'],raw[1])
        if status=='queued' and any(i not in ids and overlaps(w) for i,w in words.items()):status='HOLD_NEIGHBOR'
        if status=='queued':
            pad=max((raw[3]-raw[1])*.15,1)
            expanded=[raw[0]-pad,raw[1]-pad,raw[2]+pad,raw[3]+pad]
            if not (0<=expanded[0] and 0<=expanded[1] and expanded[2]<=layout['width'] and expanded[3]<=layout['height']):
                status='HOLD_EDGE_CLIP'
            for word_id,w in words.items():
                if word_id in ids:continue
                intersection=max(0,min(w['x1'],expanded[2])-max(w['x0'],expanded[0]))*max(0,min(w['y1'],expanded[3])-max(w['y0'],expanded[1]))
                if intersection>.1*(w['x1']-w['x0'])*(w['y1']-w['y0']):
                    status='HOLD_NEIGHBOR';break
        if status=='queued' and prior and len(ids)>1 and {t['word_index'] for t in prior}==set(ids):status='HOLD_PARTIAL_HISTORICAL_ONLY'
        if status=='queued' and len(ids)==1 and prior:status='reuse_historical'
        related={}
        for task in plan['tasks']:
            if not task.get('bbox') or task['action'] not in ('reread_region','reread_token','reread_row'):continue
            if contains(coords,task['bbox']) and set(task['word_indices'])<=set(ids):
                for proof in task['gaps']:related[proof['gap_id']]=proof
        related[gap['gap_id']]=dict(gap_id=gap['gap_id'],fingerprint=fingerprint(gap),type=gap['type'],reason=gap['reason'])
        identity=dict(lot=lot,ref=ref,source_digest=digest,layout_revision=rev,page_sha=page_sha,
                      page_no=page_no,rotation_ccw=geom.get('rotation_ccw'),bbox=raw,word_indices=ids,policy=policy(),predecessor=prior_page)
        task_id=fingerprint(identity)
        task=tasks.setdefault(task_id,dict(task_id=task_id,identity=identity,state=status,geometry_gaps=[],
                                         candidate=candidate,prior_token_receipts=prior,related={},source_tokens=selected))
        if task['candidate']!=candidate or task['state']!=status:
            task['state']='HOLD_CONFLICTING_REGION'
        task['geometry_gaps'].append(dict(gap_id=gap['gap_id'],gap_sha256=fingerprint(gap)))
        task['related'].update(related)
    # Containment is scheduling, never evidence closure. Do not reread a
    # subregion with identical source/line/value hints; preserve all gap proofs.
    values=list(tasks.values())
    for child in values:
        if child['state']!='queued':continue
        ci=child['identity']
        for parent in values:
            pi=parent['identity']
            if parent is child or parent['state']!='queued':continue
            if (child['candidate']['line_id'],child['candidate'].get('date'),child['candidate'].get('possible_direction'))!=(parent['candidate']['line_id'],parent['candidate'].get('date'),parent['candidate'].get('possible_direction')):continue
            if set(ci['word_indices'])<set(pi['word_indices']) and contains(pi['bbox'],ci['bbox']):
                parent['related'].update(child['related'])
                parent['geometry_gaps'].extend(child['geometry_gaps'])
                child['state']='HOLD_CONTAINED_BY_REGION';child['covered_by_task']=parent['task_id']
                break
    for task in tasks.values():
        task['related']=list(task['related'].values())
        task['geometry_gaps']=list({x['gap_id']:x for x in task['geometry_gaps']}.values())
    return list(tasks.values())


def build(workspace,cache,census,revision,*,lots=(),refs=()):
    tasks=[]
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as historic:
        db.execute('BEGIN')
        need(snapshot_revision(db)==revision,'workspace_revision_changed')
        md=dict(index.execute('SELECT key,value FROM metadata'))
        cm=json.loads(historic.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
        need(md.get('schema')==GAP_SCHEMA and md.get('producer')==producer() and md.get('revision')==str(revision),'geometry_cache_stale')
        need(cm['revision']==revision and historic.execute('SELECT count(*) FROM page_results').fetchone()[0]==cm['total'],'census_stale_or_partial')
        for lot,ref,page_sha,gaps in index.execute('SELECT lot,ref,page_sha,gaps FROM candidate_pages ORDER BY lot,ref'):
            if lots and lot not in lots or refs and ref not in refs:continue
            page=page_from(db,lot,ref)
            need(fingerprint(page)==page_sha,'effective_page_changed')
            row=historic.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            need(row is not None,'census_missing_candidate')
            record=json.loads(row[0]);need(record.get('effective_page_sha256')==page_sha,'census_page_changed')
            tasks.extend(region_tasks(lot,page,json.loads(gaps),record,predecessor(db,lot,ref)))
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_plan')
    if refs:need(set(refs)<={task['identity']['ref'] for task in tasks},'unknown_geometry_page_selection')
    tasks.sort(key=lambda t:(t['state']!='queued',t['state']!='reuse_historical',t['identity']['lot'],t['identity']['ref'],t['identity']['bbox'][1],t['identity']['bbox'][0]))
    # A bounded pilot cannot spend its whole budget in the first alphabetical lot.
    # Round-robin block then lot, preserving deterministic physical order within each lot.
    buckets=defaultdict(lambda:defaultdict(deque))
    for task in tasks:buckets[task['identity']['lot'].split('/')[0]][task['identity']['lot']].append(task)
    ordered=[]
    while buckets:
        for block in sorted(list(buckets)):
            lots=buckets[block]
            first=next(iter(lots)); queue=lots.pop(first)
            ordered.append(queue.popleft())
            if queue:lots[first]=queue
            if not lots:del buckets[block]
    tasks=ordered
    return seal(dict(schema=SCHEMA,workspace_revision=revision,cache_identity=md['identity'],policy=policy(),
                     counts=dict(Counter(t['state'] for t in tasks)),tasks=tasks))


def historical_index(paths,seals):
    result={}
    if not seals:return result
    for root in paths:
        for path in Path(root).glob('*.json'):
            try:
                doc=json.loads(path.read_bytes());mark=doc.get('checkpoint_sha256')
                if mark not in seals:continue
                need(mark==fingerprint({k:v for k,v in doc.items() if k!='checkpoint_sha256'}),'historical_outer_hash')
                value=verify(doc['result']);i=value['identity'];selection=doc['selection_identity']
                need(value['status']=='complete' and i==selection['identity'] and i['layout_digest']==selection['plan_layout_revision'],'historical_identity')
                need(mark not in result,'duplicate_historical_receipt')
                result[mark]=(path,doc)
            except (ValueError,TypeError,KeyError,OSError):continue
    return result


def historical_read(task,index):
    i=task['identity'];prior=task['prior_token_receipts'];w=task['source_tokens'][0]
    for claim in prior:
        found=index.get(claim['checkpoint_sha256'])
        if found is None:continue
        path,doc=found;value=doc['result'];old=value['identity']
        if claim['word_index']!=w['word_index'] or (claim.get('policy') is not None and claim['policy']!=old['policy']):continue
        ref=f"runs/{old['lot']}/documents/{old['document']}#p{old['page_no']}"
        if (old['lot'],ref,old['source_digest'],old['layout_digest'],int(old['page_no']))!=(i['lot'],i['ref'],i['source_digest'],i['layout_revision'],i['page_no']):continue
        records=[z for z in value['results'] if z['word_index']==w['word_index'] and z['original']==w['text'] and z['bbox']==i['bbox'] and z.get('status')!='failed' and z.get('readings')]
        if len(records)==1:
            return records[0]['readings'],dict(checkpoint_sha256=claim['checkpoint_sha256'],file_sha256=file_digest(path),historical_policy=old['policy'])
    return None,None


def proposal(task,readings):
    candidate=task['candidate']
    raw=candidate['text']
    valid=(isinstance(readings,list) and len(readings)==2 and {r.get('variant') for r in readings}=={'raw','contrast'})
    decision=ocr_recovery_policy.decision({'original':raw},readings) if valid else {'status':'unresolved_invalid_variants'}
    literal=decision.get('proposed')
    observed=ocr_recovery_policy.explicit_clock(literal or '',exact=True)
    # A clock-looking reread without explicit direction is not an event.
    suggested=None
    if observed and observed[3] and observed[0]==candidate.get('possible_direction'):
        suggested=dict(date=candidate['date'],time=f'{observed[1]:02}:{observed[2]:02}',direction=observed[0])
    return dict(decision=decision,proposed_literal=literal,suggested_event=suggested,approval_required=True,
                proof_status='CORRELATED_OCR_ONLY',canonical_gap_ids=[x['gap_id'] for x in task['geometry_gaps']],
                pending_gap_proofs=[x['gap_id'] for x in task['related']],admission='HOLD_VISUAL_OR_INDEPENDENT_PROOF')


def execute(workspace,cache,census,plan,out,*,max_reads,max_historical=40,history_paths=(),reader=None):
    """Read only sealed exact ROI tasks. Per-ROI receipts are resumable and immutable."""
    need(type(max_reads) is int and 1<=max_reads<=MAX_READS and type(max_historical) is int and 0<=max_historical<=100,'invalid_read_budget')
    start=monotonic();read_seconds=0.0
    verify(plan);need(plan['schema']==SCHEMA and plan['policy']==policy(),'plan_policy_changed')
    revision=plan['workspace_revision'];out=Path(out).resolve()
    # Do not let a self-checksummed but unbound JSON authorize a different region.
    with closing(read_db(cache)) as index,closing(read_db(census)) as historic:
        md=dict(index.execute('SELECT key,value FROM metadata'))
        cm=json.loads(historic.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
        need(md.get('schema')==GAP_SCHEMA and md.get('producer')==producer() and md.get('revision')==str(revision)
             and md.get('identity')==plan['cache_identity'] and cm['revision']==revision,'plan_cache_changed')
    need(len({t['task_id'] for t in plan['tasks']})==len(plan['tasks']),'duplicate_plan_task')
    store=PDFSources(Path(workspace).resolve().parent/'sources');reader=reader or CellReader()
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_revision_changed')
    counts=Counter();results=[]
    historical_tasks=[t for t in plan['tasks'] if t['state']=='reuse_historical' and not (out/'regions'/(t['task_id']+'.json')).exists()][:max_historical]
    claims={x['checkpoint_sha256'] for t in historical_tasks for x in t['prior_token_receipts']}
    history=historical_index(history_paths,claims)
    with run_lease(out/'run.lock'):
        for task in plan['tasks']:
            state=task['state'];i=task['identity'];task_id=task['task_id']
            if state not in ('queued','reuse_historical'):
                counts[state]+=1;continue
            need(task_id==fingerprint(i),'task_identity_changed')
            path=out/'regions'/(task_id+'.json')
            if not path.exists() and state=='queued' and counts['new_reads']>=max_reads:
                counts['deferred_budget']+=1;continue
            if not path.exists() and state=='reuse_historical' and task not in historical_tasks:
                counts['deferred_historical_budget']+=1;continue
            key=(i['lot'],i['ref'])
            with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as historic:
                db.execute('BEGIN')
                need(snapshot_revision(db)==revision,'workspace_revision_changed')
                page=page_from(db,*key)
                prior=predecessor(db,*key)
                need(fingerprint(page)==i['page_sha'] and prior==i['predecessor'],'effective_or_predecessor_changed')
                row=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',key).fetchone()
                evidence=historic.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',key).fetchone()
                need(row is not None and evidence is not None and row[0]==fingerprint(page),'plan_candidate_changed')
                canonical={t['task_id']:t for t in region_tasks(key[0],page,json.loads(row[1]),json.loads(evidence[0]),prior)}
                need(canonical.get(task_id)==task,'plan_task_not_canonical')
            pdf=store.resolve(i['source_digest'])
            if pdf is None:
                counts['HOLD_PDF']+=1;continue
            if path.exists():
                result=verify(json.loads(path.read_bytes()));need(result['task']==task,'checkpoint_task_changed')
                counts['reused_checkpoint']+=1
            elif state=='reuse_historical':
                readings,witness=historical_read(task,history)
                if readings is None:
                    counts['HOLD_HISTORICAL_RECEIPT_MISSING']+=1;continue
                result=seal(dict(schema=SCHEMA,task=task,readings=readings,historical=witness,status='historical_evidence',proposal=proposal(task,readings)))
                write(path,result);counts['reused_historical']+=1
            else:
                counts['new_reads']+=1
                read_start=monotonic()
                try:
                    import pymupdf
                    layout=page['integration_context']['spatial_context']
                    need(fingerprint(layout)==i['layout_revision'] and layout.get('rotation_ccw')==i['rotation_ccw'] and i['rotation_ccw'] in (0,90,180,270),'rotation_or_layout_changed')
                    with pymupdf.open(pdf) as doc:
                        need(1<=i['page_no']<=len(doc),'page_number_invalid')
                        source_box(layout,doc[i['page_no']-1],i['bbox'])
                        readings=reader(doc[i['page_no']-1],layout,i['bbox'])
                    need(store.resolve(i['source_digest'])==pdf,'pdf_changed_during_read')
                    result=seal(dict(schema=SCHEMA,task=task,readings=readings,historical=None,status='proposal',proposal=proposal(task,readings)))
                except (ValueError,OSError,RuntimeError,ImportError) as exc:
                    result=seal(dict(schema=SCHEMA,task=task,readings=[],status='HOLD_READ_FAILED',error=type(exc).__name__))
                read_seconds+=monotonic()-read_start
                with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_read')
                write(path,result)
            counts[result['status']]+=1
            results.append(dict(task_id=task_id,path=str(path.relative_to(out)),checksum=result['checksum'],status=result['status']))
        with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_recovery')
        report=seal(dict(schema=SCHEMA,workspace_revision=revision,plan_sha256=plan['checksum'],counts=dict(counts),regions=results,publication='none',seconds=round(monotonic()-start,3),new_read_seconds=round(read_seconds,3),seconds_per_new_read=round(read_seconds/counts['new_reads'],3) if counts['new_reads'] else None))
        write(out/'report.json',report)
    return report
