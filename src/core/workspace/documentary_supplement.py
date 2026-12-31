"""Prepare one additive supplement to one previously sealed documentary source."""
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.documentary_additions import (
    OPERATION, ORIGIN, SCHEMA, literal, sealed, validate_item, verify,
)
from core.workspace.documentary_supplement_evidence import evidence, require


def check_prior(db, lot, payload, detail):
    """Only the exact one active source, with all original events still attached."""
    ref = payload['ref']
    require(payload['aliases'] == [[lot, ref]], 'alias')
    sources = db.execute('select id,kind,origin,active,payload from sources where lot=? and ref=?',
                         (lot, ref)).fetchall()
    require(len(sources) == 1, 'source_count')
    ident, kind, origin, active, raw = sources[0]
    prior = json.loads(raw)
    verify(prior)
    require((kind, origin, active) == ('history', ORIGIN, 1)
            and ident == fingerprint([lot, ref, kind, prior])
            and payload['supplements'] == [ident, sha256(raw.encode()).hexdigest()]
            and prior['schema'] == SCHEMA and prior['operation'] == OPERATION
            and all(prior[k] == payload[k] for k in ('ref', 'page', 'source_digest', 'aliases'))
            and not prior.get('duplicate_group') and not prior.get('supplements'), 'source_changed')
    if payload['previous_digest'] is not None:
        require(payload['previous_digest'] == prior['digest'], 'inventory_prior')
    page = detail['page']
    record = page['page_record']
    employee = record['source_employee']
    require(employee and sha256(employee.encode()).hexdigest() == payload['employee_sha256']
            and not record.get('source_mismatch') and record['source_digest'] == prior['source_digest']
            and page['page_ref'] == ref and int(record['page_no']) == prior['page'], 'identity')
    entities = [e for e in page['entities'] if e['type'] == 'event']
    ready = {i: json.loads(v) for i, v in db.execute(
        'select entity_id,payload from ready_projection where lot=? and ref=?', (lot, ref))}
    require(ready and fingerprint(ready) == payload['ready_sha256']
            and len(entities) == len(ready) == len(prior['events'])
            and {e['id'] for e in entities} == set(ready)
            and all(not e.get('excluded') and e['provenance']['origin'] == ORIGIN
                    and e['provenance']['integration_id'] == prior['digest']
                    and list(literal(e)) == list(validate_item(e['documentary_evidence']))
                    and e['documentary_evidence'] in prior['events']
                    and e['value'] == ready[e['id']] for e in entities), 'prior_events')
    targets = {validate_item(e) for e in payload['events']}
    require(len(targets) == len(payload['events']), 'duplicate_literal')
    positions = set()
    for item in prior['events'] + payload['events']:
        anchor = item['pdf_anchor']
        require(anchor['source_digest'] == prior['source_digest']
                and anchor['page'] == prior['page'] and tuple(anchor['bbox']) not in positions,
                'anchor_collision')
        positions.add(tuple(anchor['bbox']))
    # Check all other files of this identity, including month boundaries.
    for stamp, direction in db.execute(
            "select json_extract(payload,'$.event_ts'),json_extract(payload,'$.event_kind') "
            "from ready_projection where lot=? and json_extract(payload,'$.source_employee')=?",
            (lot, employee)):
        require((stamp[:10], stamp[11:16], direction) not in targets, 'duplicate_employee_event')


def check_activation(db, lot, ref, source_id, active):
    rows = db.execute('select id, payload, active from sources where lot=? and ref=? and origin=?',
                      (lot, ref, ORIGIN))
    enabled = {ident: raw for ident, raw, flag in rows if (active if ident == source_id else flag)}
    for raw in enabled.values():
        value = json.loads(raw)
        if 'supplements' in value:
            verify(value)
            ident, digest = value['supplements']
            require(ident in enabled and sha256(enabled[ident].encode()).hexdigest() == digest,
                    'dependency')


def verify_delta(lot, prior, current, composed, targets):
    """Match the actual new rows by reference, entity ID and full payload."""
    for table, size in (('detail_projection', 2), ('explorer_projection', 3)):
        require({tuple(r[:size]) for r in prior[table]} ==
                {tuple(r[:size]) for r in current[table]}, 'projection_keys')
    old = {tuple(r[:3]) for r in prior['ready_projection']}
    actual = {tuple(r[:3]): json.loads(r[3]) for r in current['ready_projection']
              if tuple(r[:3]) not in old}
    expected = {}
    for page in composed['documents'][0]['pages']:
        ref = page['page_ref']
        if ref in targets:
            for entity in page['entities']:
                if entity['type'] == 'event' and literal(entity) in targets[ref]:
                    expected[lot, ref, entity['id']] = entity['value']
    require(len(expected) == sum(map(len, targets.values())) and expected == actual, 'ready_delta')


def _contract():
    from core.workspace import (
        documentary_addition_admission, documentary_addition_proofs, documentary_addition_storage,
        documentary_additions, documentary_inventory, documentary_supplement_evidence,
        documentary_supplement_journal,
    )
    paths = [__file__, documentary_addition_admission.__file__, documentary_addition_proofs.__file__,
             documentary_addition_storage.__file__, documentary_additions.__file__,
             documentary_inventory.__file__, documentary_supplement_evidence.__file__,
             documentary_supplement_journal.__file__]
    return fingerprint([file_digest(Path(path)) for path in paths])


def prepare_supplement(workspace, registry, *, registry_sha256, ref, revision, inventory=None):
    """The approved object is the rebuilt one-ref bundle, never the HOLD inventory."""
    from core.workspace.documentary_addition_proofs import check_current

    with progress_operation(f'Documentary supplement | evidence | revision={revision}', total=1) as op:
        evidence_revision, prior, events, prior_digest = evidence(
            registry, registry_sha256, ref, inventory)
        lot = prior['lot']
        source_id = prior['sources'][0][0]
        digest, page = prior['key'].rsplit('-', 1)
        op.phase('Documentary supplement | verify source, aliases and prior events', total=len(events))
        with closing(replay.ro(Path(workspace))) as db:
            db.execute('BEGIN')
            require(evidence_revision <= revision == replay.revision(db), 'revision')
            row = db.execute('select payload from detail_projection where lot=? and ref=?',
                             (lot, ref)).fetchone()
            require(row is not None, 'missing_detail')
            detail = replay.unpack(row[0])
            payload = sealed(dict(
                schema=SCHEMA, operation=OPERATION, ref=ref, page_ref=ref, page=int(page),
                source_digest=digest, aliases=[[lot, ref]], baseline_detail=fingerprint(detail),
                supplements=[source_id, prior['source_hashes'][source_id]],
                employee_sha256=prior['identity'], ready_sha256=fingerprint(prior['events']),
                registry_sha256=registry_sha256, previous_digest=prior_digest, events=events))
            bundle = sealed(dict(
                schema=SCHEMA, revision=revision, evidence_revision=evidence_revision,
                lot=lot, pages=[payload], expected_count=len(events), contract=_contract(),
                supplement=dict(registry=str(Path(registry).resolve()),
                                registry_sha256=registry_sha256, ref=ref, revision=revision,
                                inventory=inventory)))
            check_current(db, bundle, supplement=True)
        op.advance(len(events))
        op.finish(details=f'validated={len(events)} added=0 output=memory')
        return bundle
