"""Summaries from canonical pages. No dependencies on previous publications."""
from collections import Counter

from core.semantic.diagnostics import spatial_warning
from core.semantic.models import CLOSED


def snapshot(pages):
    states, categories, warnings = Counter(), Counter(), Counter()
    gaps = {}
    required = reviewable = 0
    for page in pages:
        quality = page['quality']
        state = quality.get('effective_state', quality['parser'])
        states[state] += 1
        flag = page['page_record'].get('review_required')
        required += state not in CLOSED if flag is None else str(flag).lower() in ('true', '1')
        current = gaps[page['page_ref']] = {}
        pending = False
        for gap in page['gaps']:
            status = gap['status']
            current[gap['gap_id']] = status
            category = 'reviewable' if gap['reviewable'] else 'not_reviewable'
            categories[category, status] += 1
            pending |= gap['reviewable'] and status == 'OPEN'
        reviewable += pending
        for entity in page['entities']:
            warning = spatial_warning(entity)
            if warning:
                warnings[entity['type'], warning] += 1
    return gaps, dict(page_states=dict(states), review_required=required,
                      pages_with_reviewable_gaps=reviewable,
                      gap_categories={k: {s:n for (c,s),n in categories.items() if c == k}
                                      for k in ('reviewable','not_reviewable')},
                      graphical_warnings={f'{t}.{w}':n for (t,w),n in warnings.items()})


def final_report(pages, baseline):
    before, parsed = baseline
    after, effective = snapshot(pages)
    if before.keys() != after.keys():
        raise ValueError('Page set changed during reconciliation')
    transitions, methods = Counter(), Counter()
    quality = {}
    for page in pages:
        ref = page['page_ref']
        old, new = before[ref], after[ref]
        if old.keys() - new.keys():
            raise ValueError('Parser gap removed during reconciliation')
        for gap in page['gaps']:
            source = old.get(gap['gap_id'], 'NEW')
            transitions[source + '->' + gap['status']] += 1
            if gap['status'] in ('RESOLVED', 'COVERED'):
                methods[gap['resolution_method']] += 1
        q = page['quality']
        if old != new or q['state_history'] or q['effective_state'] != q['parser_state']:
            quality[ref] = q
    return dict(quality_by_page=quality,
                gap_resolution=dict(transitions=dict(transitions), methods=dict(methods),
                                    newly_resolved=transitions['OPEN->RESOLVED'],
                                    newly_covered=transitions['OPEN->COVERED'],
                                    reopened=transitions['RESOLVED->OPEN'] + transitions['COVERED->OPEN'],
                                    new_historical=sum(len(after[r])-len(before[r]) for r in before)),
                **{k:dict(parsed=v, effective=effective[k]) for k,v in parsed.items()})
