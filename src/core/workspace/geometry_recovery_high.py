"""Explicit high-confidence malformed-clock ROI pilot, independent of default recovery policy."""
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import date
from functools import lru_cache
import json
from math import isfinite
from pathlib import Path
import re
from time import monotonic

from core.documents import ocr_recovery_policy
from core.documents.ocr_recovery_reader import CellReader, source_box
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.semantic.models import event_pairing_status
from core.integration.revision_values import event_attributes
from core.tools.expected_punch_effective_filter import Coverage
from core.workspace.expected_punch_gaps import SCHEMA as GAP_SCHEMA, producer, snapshot_revision, QUALIFIER
from core.workspace.geometry_recovery import (need,read_db,seal,verify,write,policy as base_policy,page_from,
                                              predecessor,page_eligibility,region_tasks,proposal)
from core.workspace.recovery_plan import union

SCHEMA='nursind.geometry_recovery.high_malformed.v1'
TRIAGE_SCHEMA='nursind.expected_punch.high_confidence_replay_triage.v1'
MAX_FRESH=30
DECISION='LOCAL_ROI_RECOVERY_CANDIDATE_NEW_HIGH_POLICY_REQUIRED'
FAMILIES={'MALFORMED_CLOCK_LIKE','COMPACT_NUMERIC_CLOCK_LIKE'}
GATES={'date_physical_anchor','geometry_exact','known_rotation','strong_lane','known_direction',
       'no_prior_or_low_or_queued','no_limitation','no_physical_conflict','no_effective_same_tuple'}
CLOCK=re.compile(r'^(?:[01]?\d|2[0-3])[:.,][0-5]\d$|^24[:.,]00$')
COMPACT=re.compile(r'^(?:[01]\d|2[0-3])[0-5]\d$|^2400$')
CAUSAL=re.compile(r'^(?:REC\.?|RETR\.?|CORSI?|CONCIL\.?|AC\s+COM|RRR|OROLOGIO(?:\s+PRESENZA)?|VERSO\s*:|ENTRATA|USCITA|INGRESSO|PERM\w*|FERIE|RIPOSO|AGG\.?\s*FAC|MALATTIA|CONGEDO|ASSENZA|MENS[A.]?)(?:\s|$|\.|:)',re.I)


@lru_cache(maxsize=1)
def policy():
    return fingerprint([base_policy(),file_digest(Path(__file__)),SCHEMA])


def allowlist(path,sha,revision):
    need(file_digest(path)==sha,'high_triage_seal_mismatch')
    data=verify(json.loads(Path(path).read_bytes()))
    need(data['schema']==TRIAGE_SCHEMA and data['revision']==revision and data['provisional_candidates_not_verified'] is True,'high_triage_identity')
    records={fingerprint(r) for r in data['records']}
    rows=data['bounded_roi_recovery_pilot']
    need(0<len(rows)<=100 and len({(r['lot'],r['ref'],r['roi_id']) for r in rows})==len(rows),'high_pilot_invalid')
    need(all(fingerprint(r) in records for r in rows),'high_pilot_not_in_census_triage')
    return rows


def overlap(a,b):
    return min(a[2],b[2])>max(a[0],b[0]) and min(a[3],b[3])>max(a[1],b[1])


def word_box(word):
    return [word[k] for k in ('x0','y0','x1','y1')]


def direction(candidate,layout):
    raw=candidate['text'].strip();lane=candidate['evidence']['lane'];possible=candidate.get('possible_direction')
    m=re.match(r'^([EU])(?=\s*[0-9])',raw,re.I)
    if m and sum(ch.isdigit() for ch in raw)>=3:
        return (m[1].upper(),'explicit_printed_prefix') if m[1].upper()==possible else (None,None)
    if possible not in ('E','U') or lane.get('kind') not in ('observed_header','raw_header'):
        return None,None
    hb=lane.get('header_box');line=lane.get('header_line')
    labels={'ent':'E','entrata':'E','ingresso':'E','usc':'U','uscita':'U'}
    headers=[(labels[token],word_box(w)) for w in layout['words'] if w.get('line_id')==line
             if (token:=re.sub('[^a-z]','',str(w['text']).lower())) in labels]
    if not hb or len({d for d,_ in headers})!=2:return None,None
    x=(candidate['bbox'][0]+candidate['bbox'][2])/2
    matches=[(d,b) for d,b in headers if d==possible and overlap(hb,b)]
    ordered=sorted((abs(x-(b[0]+b[2])/2),d,b) for d,b in headers)
    width=lane.get('peer_width') or 0
    if (len(matches)==1 and ordered[0][1]==possible and overlap(hb,ordered[0][2])
            and ordered[1][0]-ordered[0][0]>=max(1,.15*width) and abs(x-lane['x'])<=.65*width):
        return possible,'exact_observed_header_and_nearest_lane'
    return None,None


def source_method(workspace,page,layout):
    if isinstance(layout.get('ocr_engine'),str) and layout['ocr_engine'].strip():return 'OCR_FROZEN_ENGINE'
    root=Path(workspace).resolve().parent
    original=(root.parent/page['page_record']['source_doc_json']).resolve()
    if not original.is_relative_to(root) or not original.is_file():return None
    raw=json.loads(original.read_bytes())
    number=int(page['integration_context']['page']['page_no'])
    if raw['extraction']['source_sha256']!=page['integration_context']['page']['source_digest']:return None
    extraction=[p for p in raw['extraction']['pages'] if int(p['page_no'])==number]
    layouts=[p for p in raw['layout']['pages'] if int(p['page_no'])==number]
    if len(extraction)==len(layouts)==1 and str(extraction[0].get('method')).lower()=='ocr' and fingerprint(layouts[0])==fingerprint(layout):
        return 'OCR_EXACT_EXTRACT_RECEIPT'
    return None


def high_task(workspace,db,index,census,row,triage_sha):
    lot,ref=row['lot'],row['ref']
    page=page_from(db,lot,ref);sha=fingerprint(page);ctx=page['integration_context'];layout=ctx['spatial_context'];geom=page['geometry']
    need(sha==row['effective_page_sha256'] and fingerprint(layout)==row['layout_revision']==geom['layout_revision']
         and ctx['page']['source_digest']==row['source_digest'],'high_effective_identity_changed')
    entry=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    historical=census.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(lot,ref)).fetchone()
    need(entry is not None and historical is not None and entry[0]==sha,'high_candidate_missing')
    record=json.loads(historical[0]);need(record['effective_page_sha256']==sha,'high_census_changed')
    matches=[g for g in json.loads(entry[1]) if g['geometry_evidence']['candidate']['word_indices']==row['word_indices']
             and g['geometry_evidence']['candidate']['bbox']==row['bbox']]
    need(len(matches)==1,'high_candidate_not_unique')
    gap=matches[0];candidate=gap['geometry_evidence']['candidate'];d=gap['geometry_evidence']['disposition']
    items=[x for x in record['candidates'] if x['candidate']==candidate and x['recovery'].get('roi_id')==row['roi_id']]
    need(len(items)==1 and candidate['text']==row['raw'] and candidate['confidence']==row['confidence']
         and candidate['date']==row['printed_date'] and candidate['line_id']==row['line_id']
         and candidate['possible_direction']==row['possible_direction']==row['direction']
         and union(gap['anchor']['boxes'])==row['bbox_normalized'],'high_candidate_receipt_changed')
    item=items[0];recovery=item['recovery']
    need(row['roi_id']==fingerprint([ref,row['source_digest'],row['layout_revision'],row['bbox_normalized'],sorted(row['word_indices'])]),'high_roi_identity_changed')
    base=region_tasks(lot,page,[gap],record,predecessor(db,lot,ref))[0]
    state='queued';raw=candidate['text'].strip();coords=union(gap['anchor']['boxes'])
    words=base['source_tokens'];scores=[w.get('confidence') for w in words]
    if row['decision']!=DECISION or row['family'] not in FAMILIES or set(row['gates'])!=GATES or not all(v is True for v in row['gates'].values()):state='HOLD_TRIAGE_FAMILY'
    elif page_eligibility(page,record):state=page_eligibility(page,record)
    elif row['page_kind']!='events_table' or page.get('page_record',{}).get('page_kind')!='events_table':state='HOLD_PAGE_KIND'
    elif source_method(workspace,page,layout)!=row['source_method']:state='HOLD_SOURCE_METHOD'
    elif gap['reason']!='suspected_unrecognized_punch' or QUALIFIER.search(raw) or CAUSAL.match(raw):state='HOLD_SEMANTIC'
    elif not all(type(v) in (float,int) and isfinite(v) and 65<=v<=100 for v in scores) or min(scores)!=row['confidence']:state='HOLD_CONFIDENCE'
    elif d.get('disposition')!='UNRESOLVED_NEW_CANDIDATE' or d.get('priority')!='HIGH' or d.get('covered') or d.get('event_ids') or d.get('possible_value_ids') or d.get('existing_gap_ids'):state='HOLD_SEMANTIC'
    elif any(recovery.get(k) for k in ('prior_token_receipts','existing_roi_tasks','low_confidence_policy_tokens')) or recovery.get('plan_disposition')!='NEW_EXPECTED_ROI':state='HOLD_PRIOR_OR_CORRELATED'
    elif any(row.get(k) for k in ('prior_token_count','existing_roi_count','low_policy_count','same_tuple_ids','occupied_ids')):state='HOLD_PRIOR_OR_CORRELATED'
    elif any(layout.get(k) not in (None,0,False) or geom.get(k) not in (None,0,False) for k in ('deskew','deskew_angle','deskew_degrees')):state='HOLD_TRANSFORM'
    elif geom.get('rotation_ccw') not in (0,90,180,270) or geom['rotation_ccw']!=layout.get('rotation_ccw') or geom['rotation_ccw']!=row['rotation_ccw']:state='HOLD_ROTATION'
    elif direction(candidate,layout)!=(row['direction'],row['direction_method']):state='HOLD_DIRECTION'
    elif sum(ch.isdigit() for ch in raw)<3 or CLOCK.fullmatch(raw) or (lambda x:bool(x and x[3]))(ocr_recovery_policy.explicit_clock(raw,exact=True)):state='HOLD_LITERAL_OR_NONCLOCK'
    elif row['family']=='COMPACT_NUMERIC_CLOCK_LIKE' and not COMPACT.fullmatch(raw):state='HOLD_TRIAGE_FAMILY'
    else:
        try:date.fromisoformat(candidate['date'])
        except (ValueError,TypeError):state='HOLD_ASSOCIATION'
    lane=candidate['evidence']['lane'];peer_count=len(set(lane.get('peer_lines',[]))-{candidate['line_id']})
    if state=='queued' and (peer_count<3 or peer_count!=row['peer_count'] or lane.get('support') not in ('header_plus_peer','repeated_explicit_lane') or not lane['left']<=(row['bbox'][0]+row['bbox'][2])/2<=lane['right']):
        state='HOLD_WEAK_GEOMETRY'
    if state=='queued':
        fresh=Coverage(layout,page,row['source_digest'],row['layout_revision']).classify(candidate)
        if fresh!=d:state='HOLD_PHYSICAL_CONFLICT'
    if state=='queued':
        row_entities=[e for e in page['entities'] if e['type']=='daily_row' and not e.get('excluded') and e['anchor'].get('layout_revision')==row['layout_revision'] and candidate['line_id'] in e['anchor'].get('line_ids',[]) and set(candidate['word_indices'])<=set(e['anchor'].get('word_indices',[]))]
        dates=[e for e in page['entities'] if e['type']=='date' and not e.get('excluded') and len(row_entities)==1 and e.get('parent_id')==row_entities[0]['id'] and e['value']['date']==candidate['date'] and not e['value'].get('weekday_mismatch') and e['anchor'].get('layout_revision')==row['layout_revision'] and e['anchor'].get('word_indices') and candidate['line_id'] in e['anchor'].get('line_ids',[])]
        if len(row_entities)!=1 or row_entities[0]['id']!=row['row_id'] or len(dates)!=1 or [dates[0]['id']]!=row['date_entity_ids']:state='HOLD_DATE_ANCHOR'
    if state=='queued':
        hints=set(candidate.get('possible_clock_cores') or [])
        if row.get('time_hint'):hints.add(row['time_hint'])
        for event in page['entities']:
            if event['type']!='event' or event.get('excluded'):continue
            anchor=event.get('anchor') or {}
            if anchor.get('layout_revision')==row['layout_revision'] and (set(candidate['word_indices']) & set(anchor.get('word_indices',[])) or any(overlap(coords,b) for b in anchor.get('boxes',[]) if len(b)==4)):
                state='HOLD_PHYSICAL_CONFLICT';break
            if event_pairing_status(event)=='READY':
                attrs=event_attributes(event)
                if attrs['date']==candidate['date'] and attrs['direction']==row['direction'] and attrs['time'] in hints:
                    state='HOLD_POSSIBLE_VALUE';break
    if state=='queued':
        rawbox=row['bbox'];pad=max((rawbox[3]-rawbox[1])*.15,1);expanded=[rawbox[0]-pad,rawbox[1]-pad,rawbox[2]+pad,rawbox[3]+pad]
        if not (0<=expanded[0] and 0<=expanded[1] and expanded[2]<=layout['width'] and expanded[3]<=layout['height']):state='HOLD_EDGE_CLIP'
        for w in layout['words']:
            if w['word_index'] in row['word_indices']:continue
            b=word_box(w)
            inter=max(0,min(b[2],expanded[2])-max(b[0],expanded[0]))*max(0,min(b[3],expanded[3])-max(b[1],expanded[1]))
            if overlap(rawbox,b) or inter>.1*(b[2]-b[0])*(b[3]-b[1]):state='HOLD_NEIGHBOR';break
    identity=dict(base['identity'],policy=policy(),mode='high_malformed_opt_in',triage_sha256=triage_sha,triage_row_sha256=fingerprint(row),roi_id=row['roi_id'])
    return dict(base,identity=identity,task_id=fingerprint(identity),state=state,triage_row=row)


def context_check(db,index,census,revision):
    need(snapshot_revision(db)==revision,'workspace_revision_changed')
    md=dict(index.execute('SELECT key,value FROM metadata'))
    cm=json.loads(census.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
    need(md.get('schema')==GAP_SCHEMA and md.get('producer')==producer() and md.get('revision')==str(revision),'geometry_cache_stale')
    need(cm['revision']==revision and census.execute('SELECT count(*) FROM page_results').fetchone()[0]==cm['total'],'census_stale_or_partial')
    return md['identity']


def build(workspace,cache,census,triage,triage_sha,revision,*,limit=MAX_FRESH):
    need(type(limit) is int and 1<=limit<=MAX_FRESH,'invalid_high_pilot_limit')
    rows=allowlist(triage,triage_sha,revision)
    candidates=[];holds=[]
    with closing(read_db(workspace)) as db,closing(read_db(cache)) as index,closing(read_db(census)) as history:
        db.execute('BEGIN')
        cache_id=context_check(db,index,history,revision)
        for row in rows:
            try:task=high_task(workspace,db,index,history,row,triage_sha)
            except (ValueError,TypeError,KeyError,OSError) as exc:
                holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state='HOLD_EXACT_INPUT',reason=str(exc)[:180]))
                continue
            if task['state']=='queued':candidates.append(task)
            else:holds.append(dict(lot=row['lot'],ref=row['ref'],roi_id=row['roi_id'],state=task['state']))
    # Distinct exact physical pages, balanced blocks then lots. The single B2
    # candidate is kept if eligible, never forced through a failed gate.
    groups=defaultdict(lambda:defaultdict(deque))
    for task in candidates:
        lot=task['identity']['lot'];groups[lot.split('/')[0]][lot].append(task)
    tasks=[];seen=set()
    while groups and len(tasks)<limit:
        for block in sorted(list(groups)):
            if len(tasks)>=limit:break
            lots=groups[block];lot=next(iter(lots));queue=lots.pop(lot);task=queue.popleft()
            if queue:lots[lot]=queue
            if not lots:del groups[block]
            source=(task['identity']['source_digest'],task['identity']['page_no'])
            if source not in seen:tasks.append(task);seen.add(source)
            else:holds.append(dict(lot=task['identity']['lot'],ref=task['identity']['ref'],roi_id=task['identity']['roi_id'],state='HOLD_DUPLICATE_PHYSICAL_PAGE'))
    counts=Counter(x['state'] for x in holds);counts['queued']=len(tasks);counts['eligible_before_budget']=len(candidates)
    counts['deferred_pilot_limit']=len(candidates)-len(tasks)-counts['HOLD_DUPLICATE_PHYSICAL_PAGE']
    with closing(read_db(workspace)) as db:need(snapshot_revision(db)==revision,'workspace_changed_during_plan')
    return seal(dict(schema=SCHEMA,workspace_revision=revision,cache_identity=cache_id,policy=policy(),
                     triage_sha256=triage_sha,limit=limit,counts=dict(counts),tasks=tasks,holds=holds,
                     blocks=dict(Counter(t['identity']['lot'].split('/')[0] for t in tasks))))


def execute(workspace,cache,census,triage,triage_sha,plan,out,*,reader=None):
    verify(plan)
    need(plan['schema']==SCHEMA and plan['policy']==policy() and plan['triage_sha256']==triage_sha,'high_plan_policy_changed')
    # Rebuild from the immutable selection; never trust a self-sealed plan.
    need(build(workspace,cache,census,triage,triage_sha,plan['workspace_revision'],limit=plan['limit'])==plan,'high_plan_not_canonical')
    need(len(plan['tasks'])<=MAX_FRESH,'high_budget_exceeded')
    out=Path(out).resolve();store=PDFSources(Path(workspace).resolve().parent/'sources');reader=reader or CellReader()
    start=monotonic();read_seconds=0.;counts=Counter();results=[]
    with run_lease(out/'high-recovery.lock'):
        for task in plan['tasks']:
            i=task['identity'];path=out/'regions'/(task['task_id']+'.json')
            with closing(read_db(workspace)) as db:
                db.execute('BEGIN')
                need(snapshot_revision(db)==plan['workspace_revision'],'workspace_changed')
                page=page_from(db,i['lot'],i['ref'])
                need(fingerprint(page)==i['page_sha'] and predecessor(db,i['lot'],i['ref'])==i['predecessor'],'high_predecessor_changed')
            pdf=store.resolve(i['source_digest'])
            if pdf is None:
                counts['HOLD_PDF']+=1;continue
            if path.exists():
                result=verify(json.loads(path.read_bytes()))
                need(result['task']==task,'high_checkpoint_task_changed')
                counts['reused_checkpoint']+=1
            else:
                counts['new_reads']+=1;started=monotonic()
                try:
                    import pymupdf
                    layout=page['integration_context']['spatial_context']
                    need(fingerprint(layout)==i['layout_revision'] and layout.get('rotation_ccw')==i['rotation_ccw'],'high_layout_changed')
                    with pymupdf.open(pdf) as doc:
                        need(1<=i['page_no']<=len(doc),'high_page_number')
                        source_box(layout,doc[i['page_no']-1],i['bbox'])
                        readings=reader(doc[i['page_no']-1],layout,i['bbox'])
                    need(store.resolve(i['source_digest'])==pdf,'high_pdf_changed')
                    result=seal(dict(schema=SCHEMA,task=task,readings=readings,status='proposal',proposal=proposal(task,readings)))
                except (ValueError,OSError,RuntimeError,ImportError) as exc:
                    result=seal(dict(schema=SCHEMA,task=task,readings=[],status='HOLD_READ_FAILED',error=type(exc).__name__))
                read_seconds+=monotonic()-started
                with closing(read_db(workspace)) as db:need(snapshot_revision(db)==plan['workspace_revision'],'workspace_changed_during_read')
                write(path,result)
            counts[result['status']]+=1
            results.append(dict(task_id=task['task_id'],path=str(path.relative_to(out)),checksum=result['checksum'],status=result['status']))
        with closing(read_db(workspace)) as db:need(snapshot_revision(db)==plan['workspace_revision'],'workspace_changed_during_run')
        report=seal(dict(schema=SCHEMA,workspace_revision=plan['workspace_revision'],plan_sha256=plan['checksum'],
                         counts=dict(counts),regions=results,publication='none',seconds=round(monotonic()-start,3),
                         new_read_seconds=round(read_seconds,3),seconds_per_new_read=round(read_seconds/counts['new_reads'],3) if counts['new_reads'] else None))
        write(out/'report.json',report)
    return report
