"""Append-only classification revisions in the lot's integration history.

A classification is not evidence that any individual gap has been resolved.
Revisions require an exact canonical page revision; a reparse with changed
evidence makes them conflicting until the operator explicitly reviews again.
"""
from collections import defaultdict
from uuid import uuid4

from core.events.extraction.versioning import utc_now
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import CLOSED

OPERATIONS = frozenset({'SET_PAGE_STATE', 'RESET_PAGE_STATE'})
STATES = ('COMPLETE', 'PARTIAL', 'AMBIGUOUS', 'UNRECOGNIZED',
          'UNSUPPORTED', 'EMPTY_VALID', 'NON_ATTENDANCE',
          'READY', 'REVIEW_REQUIRED', 'BLOCKED', 'EXCLUDED', 'CLOSED_WITH_LIMITATIONS')


def is_page_revision(item):
    return item.get('operation') in OPERATIONS


def reconcile_page_revisions(views, history):
    groups = defaultdict(list)
    for item in history:
        if is_page_revision(item):
            groups[item['page_ref']].append({**item})
    entries = []
    for ref, revisions in groups.items():
        view = views.get(ref)
        last = revisions[-1]
        for item in revisions[:-1]:
            item['status'] = 'revoked' if (last['operation'] == 'RESET_PAGE_STATE'
                and last.get('revokes') == item['revision_id']) else 'superseded'
        last['status'] = ('active' if view and not view['page'].get('source_mismatch')
            and last['revision'] == view['revision']
            and last.get('source_digest') == view['page'].get('source_digest')
            else 'conflicting')
        entries.extend(revisions)
    return entries


def active_page_revision(entries):
    return next((i for i in reversed(entries)
                 if i['operation'] == 'SET_PAGE_STATE' and i['status'] == 'active'), None)


def page_quality(original, recovered, entries):
    computed = 'COMPLETE' if recovered and original not in CLOSED else original
    active = active_page_revision(entries)
    effective = active['value'] if active else computed
    return {'parser': original, 'parser_state': original, 'computed_state': computed,
            'effective_state': effective, 'effective_complete': effective in CLOSED,
            'state_origin': active['source_origin'] if active else (
                'integration_computed' if computed != original else 'parser'),
            'state_revision': active, 'state_history': entries,
            'state_conflict': any(i['status'] == 'conflicting' for i in entries)}


def submit_page_revision(root, *, document_id, page_ref, expected_revision,
                         expected_history, value, reason, reset=False):
    """Persist one operator decision under the existing parser/ingest lease."""
    from core.drive.io_json import load_json, write_json
    from core.integration.service import HISTORY
    from core.pipeline.task_store import run_lease
    from core.semantic.source import current_parsed, parser_lock
    from core.semantic.publication import read_page
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 4000:
        raise ValueError('Motivazione obbligatoria (massimo 4000 caratteri)')
    if not isinstance(reset, bool) or (not reset and value not in STATES) or (reset and value is not None):
        raise ValueError('Stato o operazione non validi')
    with run_lease(parser_lock(root)):
        parsed = current_parsed(root)
        page = read_page(root, 'parsed', document_id, page_ref, parsed)
        view = page['integration_context']
        if not reset and value in {'READY','BLOCKED','EXCLUDED','CLOSED_WITH_LIMITATIONS'}:
            from core.semantic.page_classification import incompatibility
            problem = incompatibility(page, value)
            if problem:
                raise ValueError(problem)
        if view['revision'] != expected_revision or view['page'].get('source_mismatch'):
            raise ValueError('Revisione della pagina cambiata: aggiornare Inspector')
        path = root / HISTORY
        history = load_json(str(path)) if path.exists() else []
        if fingerprint(history) != expected_history:
            raise ValueError('Storico cambiato: aggiornare Inspector')
        prior = reconcile_page_revisions({page_ref: view},
                   [i for i in history if is_page_revision(i) and i['page_ref'] == page_ref])
        last = prior[-1] if prior else None
        active = active_page_revision(prior)
        if reset and (not last or last['operation'] != 'SET_PAGE_STATE'):
            raise ValueError('Nessuna sovrascrittura da revocare')
        if not reset and active and active['value'] == value:
            return active
        item = {'operation': 'RESET_PAGE_STATE' if reset else 'SET_PAGE_STATE',
                'revision_id': uuid4().hex, 'page_ref': page_ref, 'target': page_ref,
                'revision': view['revision'], 'source_digest': view['page'].get('source_digest'),
                'source_origin': 'manual_override', 'accepted_at': utc_now(),
                'parser_state_at_acceptance': page['quality']['parser'],
                'previous_override': active['value'] if active else None,
                'value': None if reset else value, 'reason': reason.strip()}
        if reset:
            item['revokes'] = last['revision_id']
        write_json(str(path), history + [item])
        return {**item, 'status': 'active'}
