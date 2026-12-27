"""Transactional admission of missing-row diagnostics and recovery sources."""
from copy import deepcopy

from core.workspace.missing_row_detection import detect_missing_rows, recover_candidate
from core.workspace.missing_row_evidence import (CANDIDATE, RESOLUTION, candidate_source,
    resolution_source, replay_missing_rows, finalize_missing_rows)
from core.workspace.page_state_storage import require_recovery_eligible


def scan(ws, lot, ref, *, expected=None, recover=False, dry_run=False):
    with ws.transaction() as db:
        ws._check(db,expected)
        if recover and not dry_run:
            require_recovery_eligible(db, lot, ref)
        if not dry_run:ws._require_projection(db,lot)
        revision=ws._revision(db); original=ws._parsed_page(db,lot,ref)
        gaps=detect_missing_rows(original)
        result=dict(revision=revision,detected=len(gaps),added=0,recovered=0,unresolved=0,skipped=0,gaps=gaps)
        if not gaps:return result
        doc=ws._doc(db,lot,ref)
        if dry_run:
            composed=ws._compose(db,lot,doc=doc);page=ws._page(composed,ref);sources=ws._page_sources(db,lot,ref)
        else:
            current=ws._cached_page(db,lot,ref);page=current['page'];sources=current['sources']
        if (page['quality'].get('manual_classification') or {}).get('status')=='active' and (page['quality']['manual_classification'].get('state') in ('EXCLUDED','NON_ATTENDANCE')):
            result['skipped']=len(gaps);return result
    active=[s['payload'] for s in sources if s['active'] and s['kind']=='history']
    known={i['candidate_identity'] for i in active if i.get('operation')==CANDIDATE}
    resolved={i['gap_id'] for i in active if i.get('operation')==RESOLUTION}
    state={g['gap_id']:g['status'] for g in page['gaps']}
    candidates=[]; automated=[]
    for gap in gaps:
        candidate=candidate_source(original,gap)
        if candidate['candidate_identity'] not in known:candidates.append(candidate)
        if state.get(gap['gap_id']) not in (None,'OPEN'):
            result['skipped']+=1;continue
        proof=recover_candidate(original,gap) if recover and gap['gap_id'] not in resolved else None
        if proof:
            item=resolution_source(original,gap,'RECONSTRUCT',proof['date'],proof['events'],proof['reason'],automatic=True,proof=proof)
            # Preview on the composed page, but use the detector on frozen Parsed.
            trial=deepcopy(page);trial['gaps']=[g for g in trial['gaps'] if g['gap_id']!=gap['gap_id']]
            statuses=replay_missing_rows(trial,[candidate,item],original);finalize_missing_rows(trial)
            if any(x['revision_id']==item['revision_id'] and x['status']=='active' for x in statuses) and next(g for g in trial['gaps'] if g['gap_id']==gap['gap_id'])['status']=='RESOLVED':
                automated.append(item)
    result['unresolved']=len(gaps)-result['skipped']-len(automated)
    result['would_add']=len(candidates);result['would_recover']=len(automated)
    if dry_run or not candidates and not automated:return result
    # No writer lock during the before-compose. CAS rejects a concurrent change.
    checked_doc,before,snapshot_revision=ws._edit_snapshot(lot,ref,revision)
    with ws.transaction(write=True,interactive=True) as db:
        ws._check_edit_snapshot(db,lot,ref,checked_doc,snapshot_revision)
        if doc!=checked_doc:raise ValueError('Missing-row document changed')
        previous=ws._dependency_status(db,lot,doc,before)
        candidate_ids=[ws._add_source(db,lot,ref,'history','parser',i) for i in candidates]
        auto_ids={i['revision_id']:ws._add_source(db,lot,ref,'history','parser',i) for i in automated}
        after=ws._compose(db,lot,doc=doc); composed=ws._page(after,ref)
        applied={i['revision_id']:i for i in composed.get('entity_revisions',[])}
        finalized={g['gap_id']:g['status'] for g in composed['gaps']}
        rejected=[i for i in automated if applied.get(i['revision_id'],{}).get('status')!='active' or finalized.get(i['gap_id'])!='RESOLVED']
        if rejected:
            for i in rejected:db.execute('DELETE FROM sources WHERE id=?',(auto_ids[i['revision_id']],))
            after=ws._compose(db,lot,doc=doc)
        ws._check_manual_dependencies(previous,ws._dependency_status(db,lot,doc,after),set())
        ws._project(db,lot,after)
        result.update(added=len(candidate_ids),recovered=len(automated)-len(rejected),
                      unresolved=result['unresolved']+len(rejected),revision=ws._record(db,'scan_missing_rows',lot,detail={'ref':ref,'added':len(candidate_ids),'recovered':len(automated)-len(rejected)}))
        result['gaps']=[g for g in ws._page(after,ref)['gaps'] if g['type']=='missing_daily_row']
        return result


def resolve(ws,lot,ref,gap_id,action,date=None,events=None,reason='',bbox=None,*,expected=None):
    from core.events.extraction.versioning import utc_now
    doc,before,revision=ws._edit_snapshot(lot,ref,expected)
    with ws.transaction(write=True,interactive=True) as db:
        ws._check_edit_snapshot(db,lot,ref,doc,revision)
        page=ws._page(before,ref);gap=next((g for g in page['gaps'] if g['gap_id']==gap_id),None)
        if not gap:raise ValueError('Missing-row gap not found')
        item=resolution_source(page,gap,action,date,events,reason,bbox);item['accepted_at']=utc_now()
        existing=[s for s in ws._page_sources(db,lot,ref) if s['active'] and s['origin']=='manual' and s['payload'].get('operation')==RESOLUTION and s['payload'].get('gap_id')==gap_id]
        if len(existing)>1:raise ValueError('Conflicting missing-row decisions')
        result=ws._save_evidence(db,lot,ref,doc,before,item,existing[0] if existing else None)
        if next((g['status'] for g in result['page']['gaps'] if g['gap_id']==gap_id),None)!='RESOLVED':
            raise ValueError('Missing-row resolution would leave invalid dependent evidence')
        return result
