"""Resolve proven gaps in dependency order, preserving cycles and missing references."""
from collections import Counter

from core.integration.revision_values import event_attributes


def _dependencies(gaps, proofs, live, view, indirect):
    """A fully dated punch can stand alone if only the document header is missing."""
    optional = set()
    for gap in gaps:
        if (gap['type'] == 'unresolved_period' and gap['status'] in ('OPEN', 'COVERED')
                and gap['reviewable'] and not gap.get('depends_on') and not proofs.get(gap['gap_id'])):
            header = view['targets'].get(gap.get('integration_target'))
            if header and not header.get('evidence'):
                optional.add(gap['gap_id'])
    for gap in gaps:
        key = gap['gap_id']
        deps = set(gap.get('depends_on', ()))
        if gap['type'] == 'unresolved_event' and deps & optional and proofs.get(key):
            target = view['targets'].get(gap.get('integration_target')) or {}
            evidence = target.get('evidence') or {}
            event = live[proofs[key][0]]
            attrs = event_attributes(event)
            if (evidence.get('date') == attrs['date'] and evidence.get('time') == attrs['time']
                    and evidence.get('direction') == attrs['direction']):
                deps -= optional
        # A v6 row with independently observed full dates does not depend on
        # an empty, unresolved page period. Never remove other dependencies.
        if (deps & optional and proofs.get(key) and indirect.get(key, '').startswith(('ai_row_', 'ai_calendar_', 'ai_spatial_calendar_'))
                and gap['type'] in ('unresolved_date', 'unresolved_event')):
            witnesses = [live[i] for i in proofs[key]]
            if all(e['type'] == 'event' and any(
                    a.get('observed_date') == event_attributes(e)['date']
                    and (a.get('direction_method') or {}).get('method') == 'observed'
                    for a in [e.get('ai_evidence') or {}, *e.get('ai_confirmations', ())])
                    for e in witnesses):
                deps -= optional
        yield key, deps


def resolve_proofs(gaps, proofs, live, revisions, indirect, view):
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
    required = dict(_dependencies(gaps, proofs, live, view, indirect))
    done = set()
    while pending:
        ready = [key for key in pending if done.issuperset(required[key])]
        if not ready:
            break
        for key in ready:
            gap = pending.pop(key)
            ids = proofs[key]
            if gap['status'] == 'REDUNDANT':
                gap['resolved_by'] = ids
            elif key in indirect:
                gap.update(status='COVERED', resolved_by=ids, resolution_method=indirect[key],
                           resolution_origin=('parser' if indirect[key].startswith('parser_') else 'ai_integration'))
            else:
                revision = revisions.get(ids[0])
                origin = revision['source_origin'] if revision else live[ids[0]]['provenance']['origin']
                method = 'ai_event_match' if gap['type']=='unresolved_event' else 'final_entity'
                gap.update(status='RESOLVED', resolved_by=ids,
                           resolution_method='revision_match' if revision else method,
                           resolution_origin='ai_integration' if origin == 'parser' else origin)
            done.add(key)
    return done
