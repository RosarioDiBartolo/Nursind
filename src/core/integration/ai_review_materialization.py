"""Direct AI overlay on canonical parser/history output; no history mutations."""
from collections import Counter, defaultdict
from copy import deepcopy

from core.integration.ai_review_matching import candidates, event_date, protected, manual_period_entity
from core.integration.ai_calendar_recovery import CalendarRecovery, adjacent_period
from core.integration.ai_adjacent_dates import adjacent_dates
from core.integration.observation_contract import evaluate_v2
from core.integration.revision_values import event_attributes, create_event, revise_event
from core.integration.service import canonical_views
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.semantic.ai_quality import reassess
from core.integration.ai_review_state import ALGORITHM
from core.integration.calendar_source_lineage import KEY, retain_observation_identity


def validate_review(payload, views, *, historical=False):
    for page in payload['pages']:
        view = views.get(page['page_ref'])
        if not historical and (not view or page['revision'] != view['revision']):
            raise ValueError('Osservazioni AI obsolete: revisione parser diversa')
        if not view or view['page'].get('source_mismatch') or not page.get('source_digest') or page['source_digest'] != view['page'].get('source_digest'):
            raise ValueError('Osservazioni AI incompatibili: identita PDF/pagina diversa')
    # Observations are documentary readings, not parser targets. Keep the
    # accepted revision and re-associate with the new entities on the same PDF.
    report, entries = evaluate_v2(payload, views, [], 'ai_integration')
    if any(code != 'ACCEPTED' and count for code, count in report['counts'].items()):
        raise ValueError('Contratto o identita delle osservazioni AI non validi')
    # Ordinary readings retain their existing contract and IDs. Only explicitly
    # derived calendar readings may reuse unchanged predecessor observations.
    derived = {p['page_ref']: p for p in payload['pages']
               if isinstance(p.get('metadata'), dict) and KEY in p['metadata']}
    if derived:
        grouped = defaultdict(list)
        for entry in entries:
            grouped[entry['page_ref']].append(entry)
        entries = [entry for ref, rows in grouped.items() for entry in (
            retain_observation_identity(rows, derived[ref], payload['source'], views)
            if ref in derived else rows)]
    return entries


def merge_ai_documents(documents, payload, *, adjacent_recovery=True):
    return merge_ai_sources(documents, [payload], adjacent_recovery=adjacent_recovery)


def merge_ai_sources(documents, payloads, *, adjacent_recovery=True):
    """Compose independent AI batches; overlapping page readings require explicit selection."""
    views = canonical_views(documents)
    by_page, pages_input, sources = defaultdict(list), {}, {}
    incompatible = []
    for payload in payloads:
        compatible = []
        for reading in payload['pages']:
            view = views.get(reading['page_ref'])
            if not view or view['page'].get('source_mismatch') or not reading.get('source_digest') or reading['source_digest'] != view['page'].get('source_digest'):
                incompatible.append(dict(page_ref=reading['page_ref'], action='global_conflict', reason='historical_source_identity_changed'))
                continue
            compatible.append(reading)
        for item in validate_review({**payload, 'pages':compatible}, views, historical=True):
            by_page[item['page_ref']].append(item)
        for p in compatible:
            ref = p['page_ref']
            if ref in pages_input:
                raise ValueError('Multiple active AI readings for the same page; select one source')
            pages_input[ref] = p
            sources[ref] = payload['source']
    source_pages = {p['page_ref']: p for doc in documents for p in doc['pages']}
    documents = [{**doc, 'pages': [deepcopy(p) if p['page_ref'] in pages_input else p
                                   for p in doc['pages']]} for doc in documents]
    decisions = list(incompatible)
    conflicts = {d['page_ref'] for d in incompatible}
    for doc in documents:
        for index, page in enumerate(doc['pages']):
            if page['page_ref'] in conflicts:
                from core.semantic.page_state import issue_gap, refresh_state
                page = deepcopy(page)
                page['gaps'].append(issue_gap(page, 'historical_conflict', 'historical_source_identity_changed'))
                doc['pages'][index] = refresh_state(page)
    for doc in track_progress(documents, total=len(documents), stage='AI Review | unione documenti'):
        for index, page in enumerate(doc['pages']):
            ref = page['page_ref']
            if ref not in pages_input:
                continue
            original = pages_input[ref]
            page['ai_review'] = dict(source=sources[ref], status=original['status'],
                                     metadata=original.get('metadata', {}), observations=original['observations'])
            if original['status'] != 'ok':
                decisions.append(dict(page_ref=ref, action='skipped', reason='incomplete_page'))
                if original['status'] in {'error', 'skipped'}:
                    continue
            previous = source_pages[doc['pages'][index-1]['page_ref']] if index else None
            following = source_pages[doc['pages'][index+1]['page_ref']] if index+1 < len(doc['pages']) else None
            inferred = (adjacent_dates(source_pages[ref], by_page[ref], original, previous, following, by_page, pages_input)
                        if adjacent_recovery else {})
            decisions.extend(materialize_page(page, by_page[ref], views[ref], original, sources[ref],
                                              adjacent_month=adjacent_period(doc['pages'], index, by_page),
                                              inferred_dates=inferred))
    final = defaultdict(list)
    for decision in decisions:
        final[decision['page_ref']].append(decision)
    for doc in track_progress(documents, total=len(documents), stage='AI Review | rivalutazione lacune'):
        for page in doc['pages']:
            if page['page_ref'] in pages_input:
                reassess(page, final[page['page_ref']])
                page['page_record']['events_extracted'] = sum(e['type'] == 'event' and not e.get('excluded') for e in page['entities'])
    counts = dict(Counter(d['action'] for d in decisions))
    return documents, dict(algorithm=ALGORITHM, source=payloads[0]['source'] if len(payloads) == 1 else None, counts=counts, decisions=decisions)


def punch_key(entity):
    attrs = event_attributes(entity)
    return attrs['date'], attrs['time'], attrs['direction']


def observation_evidence(item, decision, original, source):
    evidence = dict(source=source, observation_id=item['observation_id'],
                    input_index=item['input_index'], date_method=decision['date_method'],
                    observed_date=item.get('date'), observed_day=item.get('day'),
                    resolved_date=decision.get('resolved_date'),
                    reported_bbox=item.get('bbox'), position_verification='unverified')
    if decision.get('date_proof'):
        evidence['date_proof'] = decision['date_proof']
    inference = ((original.get('metadata') or {}).get('direction_inference') or {}).get('events', [])
    evidence['direction_method'] = next((dict(method='page_alternation', **r) for r in inference
        if r['input_index'] == item['input_index']), dict(method='observed'))
    return evidence


def materialize_page(page, entries, view, original, source, *, adjacent_month=None, inferred_dates=None):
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
        proof = None
        if not full and method == 'missing_day' and item['input_index'] in (inferred_dates or {}):
            guessed, guess_method, candidate_proof = inferred_dates[item['input_index']]
            # A manual period is authoritative even when the observation has no day.
            if not manual_period or guessed[:7] == f"{manual_period['value']['year']:04d}-{manual_period['value']['month']:02d}":
                found, _ = candidates(item, guessed, page['entities'], view, spatial_only=True)
                # Only compatible, incomplete entities or an exact READY entity
                # may receive an inferred date; never change a known punch.
                compatible = all(all(event_attributes(e)[k] in (None, v) for k, v in
                    dict(date=guessed, time=item['time'], direction=item['direction']).items()) for e in found)
                competitors = [e for e in page['entities'] if e['type'] == 'event'
                               and event_attributes(e)['time'] == item['time']
                               and event_attributes(e)['date'] in (None, guessed)
                               and e not in found]
                if compatible and not competitors and len(found) <= 1:
                    full, method, proof = guessed, guess_method, candidate_proof
        date_resolutions[str(item['input_index'])] = dict(date=full, method=method)
        if proof:
            date_resolutions[str(item['input_index'])]['proof'] = proof
        decision = dict(page_ref=page['page_ref'], observation_id=item['observation_id'],
                        input_index=item['input_index'], date_method=method, resolved_date=full, action='unresolved')
        if proof:
            decision['date_proof'] = proof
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
        if all(d.get('date_proof') for _, d, _ in group) and (
                any(claims[e['id']] > 1 for e in found) or
                any(e['id'] in reserved for _, _, matches in group for e in matches)):
            for _, result, _ in group:
                result.update(action='protected', reason='adjacent_date_competing_entity')
            continue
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
