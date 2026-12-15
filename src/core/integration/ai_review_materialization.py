"""Direct AI overlay on canonical parser/history output; no history mutations."""
from collections import Counter, defaultdict
from copy import deepcopy

from core.integration.ai_review_matching import candidates, event_date, protected
from core.integration.observation_contract import evaluate_v2
from core.integration.revision_values import event_attributes, create_event, revise_event
from core.integration.service import canonical_views, collision_key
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
    decisions, changes = [], {}
    for doc in track_progress(documents, total=len(documents), stage='AI Review | unione documenti'):
        for page in doc['pages']:
            ref = page['page_ref']
            if ref not in pages_input:
                continue
            original = pages_input[ref]
            page['ai_review'] = dict(source=payload['source'], status=original['status'],
                                     metadata=original.get('metadata', {}), observations=original['observations'])
            if original['status'] != 'ok':
                decisions.append(dict(page_ref=ref, action='skipped', reason='incomplete_page'))
                continue
            periods = {i['value'] for i in by_page[ref] if i['type'] == 'period'}
            prepared = []
            for item in by_page[ref]:
                if item['type'] != 'event':
                    continue
                full, method = event_date(item, page['entities'], periods)
                decision = dict(page_ref=ref, observation_id=item['observation_id'], input_index=item['input_index'],
                                date_method=method, action='unresolved')
                decisions.append(decision)
                if not full or not item.get('direction'):
                    decision['reason'] = method if not full else 'missing_direction'
                    continue
                found, association = candidates(item, full, page['entities'], views[ref])
                decision['association'] = association
                prepared.append((item, full, found, decision))
            claims = Counter(e['id'] for _, _, found, _ in prepared for e in found)
            duplicates = Counter((full, item['time'], item['direction']) for item, full, _, _ in prepared)
            for item, full, found, decision in prepared:
                if (len(found) > 1 or any(claims[e['id']] > 1 for e in found)
                        or duplicates[full, item['time'], item['direction']] > 1):
                    decision.update(action='ambiguous', reason='non_unique_association')
                    continue
                target = found[0] if found else None
                if target and protected(target):
                    decision.update(action='protected', entity_id=target['id'], reason='accepted_integration_or_exclusion')
                    continue
                attrs = dict(time=item['time'], direction=item['direction'], date=full)
                previous = event_attributes(target) if target else {}
                delta = {k: v for k, v in attrs.items() if previous.get(k) != v}
                evidence = dict(source=payload['source'], observation_id=item['observation_id'],
                                input_index=item['input_index'], date_method=decision['date_method'],
                                observed_date=item.get('date'), observed_day=item.get('day'),
                                reported_bbox=item.get('bbox'), position_verification='unverified')
                inference = ((original.get('metadata') or {}).get('direction_inference') or {}).get('events', [])
                evidence['direction_method'] = next((dict(method='page_alternation', **r) for r in inference
                    if r['input_index'] == item['input_index']), dict(method='observed'))
                if target and not delta:
                    target.setdefault('ai_confirmations', []).append(evidence)
                    decision.update(action='confirmed', entity_id=target['id'])
                    continue
                revision = dict(revision_id=fingerprint([ALGORITHM, item['observation_id'], delta]),
                    changes=delta, source_origin='ai_integration', observation_ids=[item['observation_id']],
                    accepted_at=None, reason='Direct AI review policy, not an operator revision')
                if not target and (item.get('bbox') or item.get('point')):
                    revision['changes']['position'] = {k: item[k] for k in ('bbox', 'point') if item.get(k)}
                updated = revise_event(target, revision, views[ref]) if target else create_event(revision, page, views[ref])
                updated['provenance'] = {**updated['provenance'], 'origin': 'ai_integration'}
                updated['value'].update(source_origin='ai_integration', parser_id='ai_integration')
                updated['ai_evidence'] = evidence
                for key in delta:
                    updated['attribute_provenance'][key]['ai_evidence'] = evidence
                if target:
                    page['entities'] = [updated if e['id'] == target['id'] else e for e in page['entities']]
                else:
                    page['entities'].append(updated)
                changes[updated['id']] = (page, target, decision)
                decision.update(action='updated' if target else 'added', entity_id=updated['id'])
    guard_collisions(documents, changes)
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


def guard_collisions(documents, changes):
    # Equal punches on different pages are independent documentary evidence.
    # Only retain the local rollback policy for competing entities on one page.
    changes = dict(changes)
    while changes:
        groups = defaultdict(list)
        for doc in documents:
            for page in doc['pages']:
                for entity in page['entities']:
                    if entity['type'] == 'event' and event_pairing_status(entity) == 'READY':
                        value = entity['value']
                        groups[(page['page_ref'], collision_key(page['page_record'], value['event_ts'], value['event_kind']))].append(entity['id'])
        blocked = {ident for group in groups.values() if len(group) > 1 for ident in group if ident in changes}
        if not blocked:
            return
        for ident in blocked:
            page, original, decision = changes.pop(ident)
            # Keep restored entities in their source slots. Appending them in
            # set iteration order makes otherwise identical publications differ.
            if original is None:
                page['entities'] = [e for e in page['entities'] if e['id'] != ident]
            else:
                page['entities'] = [original if e['id'] == ident else e for e in page['entities']]
            decision.update(action='global_conflict', reason='employee_time_collision')
