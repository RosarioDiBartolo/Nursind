"""Reconcile gaps against final, collision-checked AI events, without changing events."""
from collections import Counter

from core.integration.page_revisions import page_quality
from core.integration.revision_values import event_attributes
from core.integration.service import closed_by_integrations
from core.semantic.models import event_pairing_status
from core.semantic.gap_evidence import final_evidence
from core.semantic.gap_coverage import indirect_proofs

POLICY = 'ai-gap-v4'
ACCEPTED = {'added', 'updated', 'confirmed'}


def _resolve(gaps, proofs, live, revisions, indirect):
    """Only proven dependencies unlock children. Missing references and cycles stay open."""
    uses = Counter((g['type'], ident) for g in gaps if g['gap_id'] not in indirect
                   for ident in proofs.get(g['gap_id'], []))
    pending = {}
    for gap in gaps:
        if gap['type'] == 'page_review' or gap['status'] not in ('OPEN', 'RESOLVED', 'COVERED', 'REDUNDANT'):
            continue
        key = gap['gap_id']
        ids = proofs.get(key, [])
        if gap['status'] in ('RESOLVED', 'COVERED'):
            gap['status'] = 'OPEN'
            for field in ('resolved_by', 'resolution_method', 'resolution_origin'):
                gap.pop(field, None)
        if ids and not (gap['type'] == 'unresolved_event' and uses[gap['type'], ids[0]] > 1):
            pending[key] = gap
    done = set()
    while pending:
        ready = [key for key,g in pending.items() if done.issuperset(g.get('depends_on', ()))]
        if not ready:
            break
        for key in ready:
            gap = pending.pop(key)
            ids = proofs[key]
            if gap['status'] == 'REDUNDANT':
                gap['resolved_by'] = ids
            elif key in indirect:
                gap.update(status='COVERED', resolved_by=ids, resolution_method=indirect[key],
                           resolution_origin='ai_integration')
            else:
                revision = revisions.get(ids[0])
                origin = revision['source_origin'] if revision else live[ids[0]]['provenance']['origin']
                method = 'ai_event_match' if gap['type']=='unresolved_event' else 'final_entity'
                gap.update(status='RESOLVED', resolved_by=ids,
                           resolution_method='revision_match' if revision else method,
                           resolution_origin='ai_integration' if origin == 'parser' else origin)
            done.add(key)
    return done


def reassess(page, decisions):
    """Revalidate all evidence on a private page after revisions and collision rollback."""
    view, quality = page['integration_context'], page['quality']
    if decisions or page.get('ai_review'):
        quality['gap_policy'] = POLICY
    if page['page_record'].get('source_mismatch'):
        return
    gaps = page['gaps'] = [dict(g) for g in page['gaps']]
    live = {e['id']:e for e in page['entities'] if not e.get('excluded')}
    accepted = {d.get('entity_id') for d in decisions if d['action'] in ACCEPTED}
    events = [(e,event_attributes(e)) for e in live.values()
              if e['type']=='event' and event_pairing_status(e)=='READY']
    ready = {e['id'] for e,_ in events}
    accepted &= ready
    revisions = {r['effective_entity_id']:r for r in page.get('entity_revisions', [])
                 if r['status']=='active' and r.get('effective_entity_id') in ready
                 and {'time','direction','date'}.intersection(r.get('changes', {}))}
    eligible = accepted | revisions.keys()
    historical, proofs = {}, {}
    has_evidence = eligible or quality.get('active_integrations')
    for gap in gaps:
        key = gap['gap_id']
        if gap['type'] == 'page_review':
            continue
        # A manual correction can retain the ID while changing the date or
        # punch. Check the corrected value against the target again.
        if gap['status'] == 'RESOLVED' and revisions.keys().isdisjoint(gap.get('resolved_by', [])):
            ids = gap.get('resolved_by', [])
            if ids and all(i in live and (live[i]['type'] != 'event' or i in ready) for i in ids):
                historical[key] = dict(gap)
                proofs[key] = ids
            continue
        target = view['targets'].get(gap.get('integration_target'))
        if target and gap['reviewable'] and gap['status'] in ('OPEN','REDUNDANT','RESOLVED','COVERED'):
            if gap['status'] == 'REDUNDANT':
                proofs[key] = final_evidence(page, gap, target, events, ready, live)
            elif has_evidence:
                proofs[key] = final_evidence(page, gap, target, events, eligible, live)
    indirect = indirect_proofs(page, events, accepted, live, proofs)
    done = _resolve(gaps, proofs, live, revisions, indirect)
    for gap in gaps:
        if gap['gap_id'] in done and gap['gap_id'] in historical:
            gap.update(historical[gap['gap_id']])
    covered = {g.get('integration_target') for g in gaps if g['gap_id'] in done}
    # Exact protected observations leave existing evidence intact. They never
    # supply a proof. A protected disagreement or exclusion still blocks closure.
    blocked = (any(d['action'] not in ACCEPTED and not (
                   d['action']=='protected' and d.get('association')=='exact' and d.get('entity_id') in ready)
                   for d in decisions) or quality.get('state_conflict')
               or any(r['status']=='conflicting' for r in page.get('entity_revisions', []))
               or any(g['status'] in ('CONFLICTING','NOT_REVIEWABLE') or
                      (g['type'] != 'page_review' and g['gap_id'] not in done) for g in gaps))
    # Discount only parser signals explained by final witnesses. Preserve
    # every unrelated validation failure and the original review workspace.
    explained = set()
    if accepted and not blocked and any(g['type'] == 'unresolved_event' and
            accepted.intersection(g.get('resolved_by', [])) for g in gaps):
        explained = {'error_unresolved_movements'}
        if 'ai_verified_calendar' in indirect.values():
            explained.add('error_day_weekday_mismatch')
        blocked = any(e['type'] == 'event' and e['id'] not in ready for e in live.values())
    recovered = bool(not blocked and covered and closed_by_integrations(view, covered, recovered_reasons=explained)
                     and all(done.issuperset(g.get('depends_on', ())) for g in gaps))
    for gap in gaps:
        if gap['type'] != 'page_review' or gap['status'] not in ('OPEN','RESOLVED'):
            continue
        if recovered:
            gap.update(status='RESOLVED', resolved_by=sorted({i for k in done for i in proofs[k]}),
                       resolution_method='page_quality',
                       resolution_origin='ai_integration' if accepted else 'integration_computed')
        else:
            gap['status'] = 'OPEN'
            for field in ('resolved_by','resolution_method','resolution_origin'):
                gap.pop(field, None)
    quality.update(page_quality(quality['parser'], recovered, quality.get('state_history', [])))
    page['page_record'].update(quality_state=quality['effective_state'],
                               review_required=not quality['effective_complete'])
