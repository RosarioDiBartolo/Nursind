"""Reconcile gaps against final, collision-checked AI events, without changing events."""

from core.integration.page_revisions import page_quality
from core.integration.revision_values import event_attributes
from core.integration.service import closed_by_integrations
from core.semantic.models import event_pairing_status
from core.semantic.gap_evidence import final_evidence
from core.semantic.page_state import refresh_state, operational, PENDING
from core.semantic.ocr_gaps import reconcile_ocr_gaps
from core.semantic.gap_dependencies import resolve_proofs
from core.semantic.gap_coverage import indirect_proofs, add_final_proofs
from core.semantic.effective_calendar import calendar_proofs
from core.semantic.gap_rows import row_proofs
from core.semantic.gap_calendar_override import calendar_override_proofs

POLICY = 'ai-gap-v10'
ACCEPTED = {'added', 'updated', 'confirmed'}


def reassess(page, decisions):
    """Revalidate all evidence on a private page after revisions and collision rollback."""
    view, quality = page['integration_context'], page['quality']
    if decisions or page.get('ai_review'):
        quality['gap_policy'] = POLICY
    if page['page_record'].get('source_mismatch'):
        refresh_state(page, decisions=decisions)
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
    revisions.update({ident:r for r in page.get('entity_revisions',[]) if r['status']=='active'
                      for ident in r.get('dependent_entity_ids',[]) if ident in ready})
    eligible = accepted | revisions.keys()
    protected = {d.get('entity_id') for d in decisions
                 if d['action'] == 'protected' and d.get('association') == 'exact'}
    historical, proofs = {}, {}
    has_evidence = eligible or quality.get('active_integrations')
    for gap in gaps:
        key = gap['gap_id']
        if gap['type'] == 'page_review':
            continue
        # A manual correction can retain the ID while changing the date or
        # punch. Check the corrected value against the target again.
        recheck = (gap.get('resolution_method') in ('ai_event_match', 'revision_match', 'final_entity')
                   and not protected.intersection(gap.get('resolved_by', ())))
        if gap['status'] == 'RESOLVED' and not recheck and revisions.keys().isdisjoint(gap.get('resolved_by', [])):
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
    row_audit = row_proofs(page, events, accepted, live, proofs, indirect)
    add_final_proofs(page, events, accepted, eligible, live, proofs, indirect)
    audit = calendar_proofs(page, events, accepted, live, proofs, indirect)
    audit.update(calendar_override_proofs(page, events, accepted, live, proofs, indirect))
    done = resolve_proofs(gaps, proofs, live, revisions, indirect, view)
    for gap in gaps:
        gap.pop('calendar_proof', None)
        gap.pop('row_proof', None)
        if gap['gap_id'] in done and gap['gap_id'] in row_audit:
            gap['row_proof'] = row_audit[gap['gap_id']]
        if gap['gap_id'] in done and gap['gap_id'] in audit:
            gap['calendar_proof'] = audit[gap['gap_id']]
        if gap['gap_id'] in done and gap['gap_id'] in historical:
            gap.update(historical[gap['gap_id']])
    reconcile_ocr_gaps(page, decisions)
    covered = {g.get('integration_target') for g in gaps if g['gap_id'] in done}
    # Exact protected observations leave existing evidence intact. They never
    # supply a proof. A protected disagreement or exclusion still blocks closure.
    dispositions=page.get('manual_ai_dispositions',{})
    handled={index for index,d in dispositions.items() if d['action']=='REJECT' or d.get('entity_id') in ready}
    blocked = (any(d['action'] not in ACCEPTED and str(d.get('input_index')) not in handled and not (
                   d['action']=='protected' and d.get('association')=='exact' and d.get('entity_id') in ready)
                   for d in decisions) or quality.get('state_conflict')
               or any(r['status']=='conflicting' for r in page.get('entity_revisions', []))
               or any(operational(g) and g['type'] != 'page_review' and
                      (g['status'] in PENDING or g['status'] == 'NOT_REVIEWABLE') for g in gaps))
    # Discount only parser signals explained by final witnesses. Preserve
    # every unrelated validation failure and the original review workspace.
    explained = set()
    if not blocked and any(g['type'] == 'unresolved_event' and
            ready.intersection(g.get('resolved_by', [])) for g in gaps):
        explained = {'error_unresolved_movements'}
        if 'ai_verified_calendar' in indirect.values() or audit or quality.get('calendar_recovery'):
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

    refresh_state(page, decisions=decisions)
