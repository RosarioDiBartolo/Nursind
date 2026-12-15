"""Direct AI overlay on canonical parser/history output; no history mutations."""
from collections import Counter, defaultdict
from copy import deepcopy

from core.integration.ai_review_matching import candidates, event_date, protected, manual_period_entity
from core.integration.ai_calendar_recovery import CalendarRecovery, adjacent_period
from core.integration.observation_contract import evaluate_v2
from core.integration.revision_values import event_attributes, create_event, revise_event
from core.integration.service import canonical_views
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.semantic.ai_quality import reassess
from core.integration.ai_review_state import ALGORITHM


def validate_review(payload, views):
    for page in payload['pages']:
        if page['page_ref'] not in views or page['revision'] != views[page['page_ref']]['revision']:
            raise ValueError('Osservazioni AI obsolete: revisione parser diversa')
    report, entries = evaluate_v2(payload, views, [], 'ai_integration')
    if any(code != 'ACCEPTED' and count for code, count in report['counts'].items()):
        raise ValueError('Contratto o identita delle osservazioni AI non validi')
    return entries


def merge_ai_documents(documents, payload):
    views = canonical_views(documents)
    entries = validate_review(payload, views)
    by_page = defaultdict(list)
    for item in entries:
        by_page[item['page_ref']].append(item)
    pages_input = {p['page_ref']: p for p in payload['pages']}
    documents = [{**doc, 'pages': [deepcopy(p) if p['page_ref'] in pages_input else p
                                   for p in doc['pages']]} for doc in documents]
    decisions = []
    for doc in track_progress(documents, total=len(documents), stage='AI Review | unione documenti'):
        for index, page in enumerate(doc['pages']):
            ref = page['page_ref']
            if ref not in pages_input:
                continue
            original = pages_input[ref]
            page['ai_review'] = dict(source=payload['source'], status=original['status'],
                                     metadata=original.get('metadata', {}), observations=original['observations'])
            if original['status'] != 'ok':
                decisions.append(dict(page_ref=ref, action='skipped', reason='incomplete_page'))
                if original['status'] in {'error', 'skipped'}:
                    continue
            decisions.extend(materialize_page(page, by_page[ref], views[ref], original, payload['source'],
                                              adjacent_month=adjacent_period(doc['pages'], index, by_page)))
    final = defaultdict(list)
    for decision in decisions:
        final[decision['page_ref']].append(decision)
    for doc in track_progress(documents, total=len(documents), stage='AI Review | rivalutazione lacune'):
        for page in doc['pages']:
            if page['page_ref'] in pages_input:
                reassess(page, final[page['page_ref']])
                page['page_record']['events_extracted'] = sum(e['type'] == 'event' and not e.get('excluded') for e in page['entities'])
    counts = dict(Counter(d['action'] for d in decisions))
    return documents, dict(algorithm=ALGORITHM, source=payload['source'], counts=counts, decisions=decisions)


def punch_key(entity):
    attrs = event_attributes(entity)
    return attrs['date'], attrs['time'], attrs['direction']


def observation_evidence(item, decision, original, source):
    evidence = dict(source=source, observation_id=item['observation_id'],
                    input_index=item['input_index'], date_method=decision['date_method'],
                    observed_date=item.get('date'), observed_day=item.get('day'),
                    resolved_date=decision.get('resolved_date'),
                    reported_bbox=item.get('bbox'), position_verification='unverified')
    inference = ((original.get('metadata') or {}).get('direction_inference') or {}).get('events', [])
    evidence['direction_method'] = next((dict(method='page_alternation', **r) for r in inference
        if r['input_index'] == item['input_index']), dict(method='observed'))
    return evidence


def materialize_page(page, entries, view, original, source, *, adjacent_month=None):
    """Represent complete observed punches, not necessarily parser associations.

    Match only against the initial page. Reserve all exact observations before
    changing any entity; an uncertain association must not erase another
    observed punch. Equal document dates, clocks and directions share one
    representative. Do not remove existing parser entities without evidence.
    """
    periods = {i['value'] for i in entries if i['type'] == 'period'}
    calendar = None
    manual_period = manual_period_entity(page['entities'])
    date_resolutions = {}
    decisions, groups = [], defaultdict(list)
    for item in entries:
        if item['type'] != 'event':
            continue
        full, method = event_date(item, page['entities'], periods)
        recovered = not full
        if recovered and not (manual_period and method in ('manual_period_conflict', 'invalid_calendar_date')):
            if calendar is None:
                calendar = CalendarRecovery(page, entries, view, adjacent_month)
            full, method = calendar.resolve(item)
        date_resolutions[str(item['input_index'])] = dict(date=full, method=method)
        decision = dict(page_ref=page['page_ref'], observation_id=item['observation_id'],
                        input_index=item['input_index'], date_method=method, resolved_date=full, action='unresolved')
        decisions.append(decision)
        if not full or not item.get('direction'):
            decision['reason'] = method if not full else 'missing_direction'
            continue
        found, association = candidates(item, full, page['entities'], view, spatial_only=recovered or method == 'manual_period_and_day')
        decision['association'] = association
        groups[(full, item['time'], item['direction'])].append((item, decision, found))

    # A complete exact punch is already represented, including an accepted
    # historical integration. Exact duplicates never require a new entity.
    ready = defaultdict(list)
    for entity in page['entities']:
        if entity['type'] == 'event' and event_pairing_status(entity) == 'READY':
            ready[punch_key(entity)].append(entity)
    reserved = {e['id'] for key in groups for e in ready.get(key, ())}

    # Count distinct semantic claims rather than repeated observations.
    options = {key: {e['id']: e for _, _, found in group for e in found
                     if e['id'] not in reserved} for key, group in groups.items()}
    claims = Counter(ident for found in options.values() for ident in found)

    for key, group in groups.items():
        full, time, direction = key
        item, decision, _ = group[0]
        exact = ready.get(key, [])
        if exact:
            target = exact[0]
            # Do not change protected entity attributes or their history.
            for observed, result, _ in group:
                target.setdefault('ai_confirmations', []).append(
                    observation_evidence(observed, result, original, source))
                result.update(action='confirmed', entity_id=target['id'], association='exact')
            continue

        found = list(options[key].values())
        manual_date = any(d['date_method'] == 'manual_period_and_day' for _, d, _ in group)
        blocked = [e for e in found if protected(e) or (manual_date and event_pairing_status(e) == 'READY')]
        if blocked:
            for _, result, _ in group:
                result.update(action='protected', entity_id=blocked[0]['id'],
                              reason='accepted_integration_or_exclusion',
                              competing_entity_ids=sorted(e['id'] for e in blocked))
            continue
        target = found[0] if len(found) == 1 and claims[found[0]['id']] == 1 else None
        attrs = dict(time=time, direction=direction, date=full)
        previous = event_attributes(target) if target else {}
        delta = {k: v for k, v in attrs.items() if previous.get(k) != v}
        evidence = observation_evidence(item, decision, original, source)
        revision = dict(revision_id=fingerprint(['ai-review-v2', item['observation_id'], delta]),
                        changes=dict(delta), source_origin='ai_integration',
                        observation_ids=[item['observation_id']], accepted_at=None,
                        reason='Direct AI review policy, not an operator revision')
        if manual_date and 'date' in delta:
            revision['attribute_sources'] = {'date': dict(origin='manual_integration',
                entity_id=manual_period['id'], method='manual_period_and_day')}
        if not target and (item.get('bbox') or item.get('point')):
            revision['changes']['position'] = {k: item[k] for k in ('bbox', 'point') if item.get(k)}
        updated = revise_event(target, revision, view) if target else create_event(revision, page, view)
        updated['provenance'] = {**updated['provenance'], 'origin': 'ai_integration'}
        updated['value'].update(source_origin='ai_integration', parser_id='ai_integration')
        updated['ai_evidence'] = evidence
        for attribute in delta:
            updated['attribute_provenance'][attribute]['ai_evidence'] = evidence
        if target:
            page['entities'] = [updated if e['id'] == target['id'] else e for e in page['entities']]
        else:
            page['entities'].append(updated)
            if found:
                decision.update(reason='non_unique_association_added',
                                competing_entity_ids=sorted(e['id'] for e in found))
            elif any(matches for _, _, matches in group):
                decision['reason'] = 'observed_punch_reserved_added'
        decision.update(action='updated' if target else 'added', entity_id=updated['id'])
        for observed, result, _ in group[1:]:
            updated.setdefault('ai_confirmations', []).append(
                observation_evidence(observed, result, original, source))
            result.update(action='confirmed', entity_id=updated['id'],
                          reason='duplicate_observation', association='exact')
        ready[key].append(updated)

    # A successful observation must be backed by the actual final READY
    # entity. Fail publication rather than silently dropping a valid punch.
    represented = {punch_key(e) for e in page['entities']
                   if e['type'] == 'event' and event_pairing_status(e) == 'READY'}
    for key, group in groups.items():
        if key not in represented and any(d['action'] != 'protected' for _, d, _ in group):
            raise ValueError(f'Complete AI punch missing from Effective: {page["page_ref"]}')
    page['ai_review']['date_resolutions'] = date_resolutions
    return decisions
