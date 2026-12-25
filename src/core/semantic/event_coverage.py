"""Measure observed punches represented in final Effective independently of parser gaps."""
from collections import Counter, defaultdict

from core.integration.ai_review_matching import event_date
from core.integration.observation_contract import normalize_observation
from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status

COUNTS = ('pages', 'reviewed_pages', 'complete_review_pages', 'incomplete_review_pages',
          'unreviewed_pages', 'pages_with_observations', 'pages_with_unrecovered', 'effective_ready',
          'observed_ai', 'represented', 'not_recovered', 'unique_complete',
          'duplicate_complete_observations', 'represented_unique',
          'represented_inferred_direction', 'represented_manual_override', 'dismissed_manual_observations')


def _key(attrs):
    return attrs['date'], attrs['time'], attrs['direction']


def page_coverage(page, decisions=()):
    """Count observation occurrences; separately count distinct complete punch keys.

    A decision is not proof of representation: inspect the final READY entities.
    Use the date resolved at publication. Older generations use their original
    scalar period rule; never credit a speculative future recovery.
    """
    review = page.get('ai_review')
    status = review.get('status') if review is not None else 'not_reviewed'
    raw = (review or {}).get('observations', ())
    periods = {o['value'] for o in raw if o.get('type') == 'period'}
    entities = page['entities']
    ready = defaultdict(list)
    for e in entities:
        if e['type'] == 'event' and event_pairing_status(e) == 'READY':
            attrs = event_attributes(e)
            ready[_key(attrs)].append(e['id'])
    ready_count = sum(map(len, ready.values()))
    by_index = {d['input_index']: d for d in decisions if 'input_index' in d}
    inference = ((review or {}).get('metadata') or {}).get('direction_inference') or {}
    inferred = {e['input_index'] for e in inference.get('events', ())}
    counts = dict.fromkeys(COUNTS, 0)
    counts.update(pages=1, reviewed_pages=int(review is not None),
                  complete_review_pages=int(status == 'ok'),
                  incomplete_review_pages=int(review is not None and status != 'ok'),
                  unreviewed_pages=int(review is None), effective_ready=ready_count)
    reasons, dates, missing = Counter(), Counter(), Counter()
    complete, represented_keys = set(), set()
    unrecovered = []
    for index, raw_item in enumerate(raw, 1):
        if raw_item.get('type') != 'event':
            continue
        item = normalize_observation(raw_item)
        counts['observed_ai'] += 1
        disposition=page.get('manual_ai_dispositions',{}).get(str(index))
        if disposition and (disposition['action']=='REJECT' or any(disposition.get('entity_id') in ids for ids in ready.values())):
            counts['represented']+=1
            counts['represented_manual_override']+=1
            counts['dismissed_manual_observations']+=disposition['action']=='REJECT'
            continue
        if str(index) in page.get('manual_ai_overrides',{}):
            # A human explicitly disposed of the observation via a revision
            # of its represented entity. Original AI input remains immutable.
            counts['represented'] += 1
            counts['represented_manual_override'] += 1
            continue
        saved = (review or {}).get('date_resolutions', {}).get(str(index))
        if saved is not None:
            full, method = saved['date'], saved['method']
        else:
            full, method = event_date(item, entities, periods)
        direction = item['direction']
        decision = by_index.get(index, {})
        if not full:
            missing['date'] += 1
        if not direction:
            missing['direction'] += 1
        if not full:
            reason = method
            if reason == 'missing_or_ambiguous_period':
                candidates = periods or {f"{e['value']['year']:04d}-{e['value']['month']:02d}"
                    for e in entities if e['type'] == 'period'
                    and e['value'].get('year') and e['value'].get('month')}
                reason = 'missing_period' if not candidates else 'ambiguous_period'
        elif not direction:
            reason = 'missing_direction'
        else:
            key = full, item['time'], direction
            dates[method] += 1
            if key in complete:
                counts['duplicate_complete_observations'] += 1
            complete.add(key)
            if key in ready:
                counts['represented'] += 1
                counts['represented_inferred_direction'] += index in inferred
                represented_keys.add(key)
                continue
            action = decision.get('action')
            reason = action if action in ('protected', 'global_conflict', 'ambiguous') else 'not_in_effective'
        reasons[reason] += 1
        unrecovered.append(dict(input_index=index, observation_id=decision.get('observation_id'),
                                time=item['time'], direction=direction, day=item['day'],
                                date=full, date_method=method, reason=reason,
                                decision=decision.get('action')))
    counts['pages_with_observations'] = int(bool(counts['observed_ai']))
    counts['unique_complete'] = len(complete)
    counts['represented_unique'] = len(represented_keys)
    counts['not_recovered'] = len(unrecovered)
    counts['pages_with_unrecovered'] = int(bool(unrecovered))
    if counts['represented'] + counts['not_recovered'] != counts['observed_ai']:
        raise ValueError('Observation coverage identity violated')
    return dict(page_ref=page.get('page_ref'), review_status=status, **counts,
                not_recovered_reasons=dict(reasons), missing_attributes=dict(missing),
                complete_date_methods=dict(dates), unrecovered=unrecovered)


def aggregate(rows):
    counts = dict.fromkeys(COUNTS, 0)
    reasons, missing, methods = Counter(), Counter(), Counter()
    for row in rows:
        for field in COUNTS:
            counts[field] += row.get(field,0)
        reasons.update(row['not_recovered_reasons'])
        missing.update(row['missing_attributes'])
        methods.update(row['complete_date_methods'])
    observed = counts['observed_ai']
    return dict(**counts, coverage_pct=round(100 * counts['represented'] / observed, 2) if observed else None,
                not_recovered_reasons=dict(reasons), missing_attributes=dict(missing),
                complete_date_methods=dict(methods))


def summarize_documents(documents, decisions=()):
    by_page = defaultdict(list)
    for decision in decisions:
        by_page[decision['page_ref']].append(decision)
    rows = [page_coverage(page, by_page.get(page['page_ref'], ()))
            for doc in documents for page in doc['pages']]
    return dict(summary=aggregate(rows), pages=rows)
