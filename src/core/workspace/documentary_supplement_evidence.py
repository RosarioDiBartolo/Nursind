"""Join a pinned reconciliation ledger with archived, positioned proposals."""
from hashlib import sha256
import json
from pathlib import Path

from core.workspace.documentary_additions import OPERATION, ORIGIN, validate_item


def require(condition, reason):
    if not condition:
        raise ValueError('supplement_' + reason)


def checked_json(path, digest):
    raw = Path(path).read_bytes()
    require(sha256(raw).hexdigest() == digest, 'changed_evidence')
    return json.loads(raw)


def _unique(items):
    found = list(items)
    require(len(found) == 1, 'ambiguous_witness')
    return found[0]


def positioned_events(rows, proofs, prior):
    """Match original ADD-only decisions to their later located counterparts."""
    files = {}
    events = []
    for row in rows:
        require(len(row['proof']) == 2, 'missing_witness')
        records = []
        for path, key in row['proof']:
            require(isinstance(key, str) and path in proofs, 'unknown_witness')
            if path not in files:
                files[path] = checked_json(path, proofs[path])
            records.append(_unique(x for x in files[path] if x['proposal_id'] == key))
        first, located = records
        require(len({proofs[p] for p, _ in row['proof']}) == 2
                and all(located.get(k) == v for k, v in first.items()), 'witness_mismatch')
        require(located['manual'] is False and located['before'] is None
                and located['existing_employee_matches'] == 0 and located['in_scope'] is True
                and located['active_sources'] == [['history', ORIGIN, 1]]
                and located['current_count'] == len(prior['events'])
                and located['current_sources'] == [[prior['sources'][0][0], 'history', OPERATION, 1]]
                and not any(value for k, value in located.items() if k.startswith('matches'))
                and all(key == located['proposal_id'] for _, key in row['proof'])
                and located['ref'] == row['ref']
                and located['pdf_sha256'] + '-' + str(located['page']) == row['key'],
                'witness_scope')
        event = dict(timestamp=located['date'] + ' ' + located['time'] + ':00',
                     direction=located['direction'], candidate_event=located['proposal_id'],
                     evidence_sha256=[proofs[p] for p, _ in row['proof']],
                     pdf_anchor=dict(coordinate_space='pdf_rendered_normalized_top_left',
                                     source_digest=located['pdf_sha256'], page=located['page'],
                                     bbox=located['bbox']))
        require(list(validate_item(event)) == row['new'], 'witness_literal')
        events.append(event)
    return events


def evidence(registry, registry_sha256, ref, inventory):
    """Resolve all pending additions for one reference, never a partial selection."""
    path = Path(registry)
    manifest = checked_json(path, registry_sha256)
    require(manifest['publication'] == 'HOLD_ONLY' and manifest['apply'] is False, 'inventory_type')

    def load(name):
        return checked_json(path.with_name(name + '.json'), manifest[name + '_sha256'])

    prior = load('backup')[ref]
    rows = [r for r in load('ledger') if r['ref'] == ref]
    require(len(prior['sources']) == 1 and prior['sources'][0][1:] == ['history', ORIGIN, 1],
            'protected_prior')
    require(all(r['status'] in ('present', 'pending_add') for r in rows), 'competing_action')
    pending = [r for r in rows if r['status'] == 'pending_add']
    require(1 <= len(pending) <= 64, 'scope_count')
    for row in pending:
        require(row['operation'] == 'ADD' and not row['prior'] and not row['other']
                and not row['local'] and row['target_id'] is None
                and row['expected_existing'] == 0 and row['after_count'] == 1
                and all(row[k] == prior[k] for k in ('lot', 'identity', 'key')),
                'unresolved_history')
    if inventory is None:
        events = positioned_events(pending, load('proofs'), prior)
        prior_digest = None
    else:
        from core.workspace.documentary_inventory import inventory_events
        events, prior_digest = inventory_events(pending, load('proofs'), prior, **inventory)
    return manifest['revision'], prior, events, prior_digest
