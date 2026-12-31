"""An existing sealed source must survive supplements and remain indispensable."""
from copy import deepcopy
from hashlib import sha256
import json
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_additions import (
    ORIGIN, OPERATION, SCHEMA, apply_additions, sealed,
)
from core.workspace.documentary_addition_proofs import check_current
from core.workspace.documentary_supplement import check_activation, verify_delta
from test_documentary_additions import database, page, payload


def sha(raw):
    return sha256(raw.encode()).hexdigest()


def case():
    db, _ = database()
    ref = 'doc#p1'
    doc = page(ref)
    doc['page_record'].update(source_employee='test')
    old = payload()
    old.pop('digest')
    old = sealed(dict(old, aliases=[['lot', ref]]))
    ident = fingerprint(['lot', ref, 'history', old])
    raw = json.dumps(old)
    doc = apply_additions(doc, [old])
    entity, = doc['entities']
    detail = dict(page=doc)
    db.execute('update detail_projection set payload=? where ref=?',
               (zlib.compress(json.dumps(detail).encode()), ref))
    db.execute('insert into sources values (?,?,?,?,?,?,?)',
               (ident, 'lot', ref, 'history', ORIGIN, raw, 1))
    db.execute('create table ready_projection (lot,ref,entity_id,payload)')
    db.execute("insert into ready_projection values ('lot',?,?,?)",
               (ref, entity['id'], json.dumps(entity['value'])))
    item = payload(time='17:00')['events'][0]
    item['direction'] = 'U'
    item['pdf_anchor']['bbox'] = [.4, .2, .5, .4]
    prior = dict(sources=[[ident, 'history', ORIGIN, 1]], source_hashes={ident: sha(raw)},
                 lot='lot', key='a' * 64 + '-1', identity=sha('test'),
                 events={entity['id']: entity['value']})
    packet = dict(schema=SCHEMA, operation=OPERATION, ref=ref, page=1, aliases=[['lot', ref]],
                  baseline_detail=fingerprint(detail), source_digest='a' * 64, events=[item],
                  supplements=[ident, sha(raw)], previous_digest=None, employee_sha256=sha('test'),
                  ready_sha256=fingerprint(prior['events']))
    return db, doc, prior, packet


def bundle(packet):
    return sealed(dict(schema=SCHEMA, lot='lot', pages=[sealed(packet)], expected_count=1,
                       revision=7, supplement={'ref': 'doc#p1'}))


def test_standard_path_still_refuses_source_and_supplement_preserves_it():
    db, doc, _, packet = case()
    proof = bundle(packet)
    with pytest.raises(ValueError, match='existing_source_protected'):
        check_current(db, proof)
    check_current(db, proof, supplement=True)
    after = apply_additions(doc, proof['pages'])
    assert len(after['entities']) == 2 and after['entities'][0] == doc['entities'][0]
    assert after['entities'][1]['observed_position']['bbox'] == [.4, .2, .5, .4]
    with pytest.raises(ValueError, match='duplicate'):
        apply_additions(after, proof['pages'])
    db.close()


@pytest.mark.parametrize('bad', [
    'inactive', 'manual', 'alias', 'review', 'baseline', 'origin', 'second', 'anchor',
    'extra_event', 'person', 'stale', 'seal', 'ready_id', 'prior_digest',
])
def test_preconditions_fail_closed(bad):
    db, doc, _, packet = case()
    statements = {
        'inactive': 'update sources set active=0',
        'manual': "update sources set origin='manual'",
        'alias': "insert into pages values ('lot','doc','dup#p1',1)",
        'review': "update canonical_review_history set status='HOLD_UNKNOWN'",
        'second': "insert into sources select * from sources",
        'stale': 'update metadata set value=8',
        'seal': "update sources set payload='{}'",
        'ready_id': "update ready_projection set entity_id='new'",
    }
    if bad in statements:
        db.execute(statements[bad])
    elif bad == 'baseline':
        packet['baseline_detail'] = ''
    elif bad == 'origin':
        packet['supplements'][1] = 'b' * 64
    elif bad == 'prior_digest':
        packet['previous_digest'] = 'c' * 64
    elif bad == 'anchor':
        packet['events'][0]['pdf_anchor']['bbox'] = [.1, .2, .3, .4]
    elif bad == 'person':
        packet['employee_sha256'] = sha('other')
    elif bad == 'extra_event':
        value = dict(doc['entities'][0]['value'], event_ts='2026-01-02 17:00:00', event_kind='U')
        db.execute("insert into ready_projection values ('lot','other','id',?)", (json.dumps(value),))
    with pytest.raises(ValueError):
        check_current(db, bundle(packet), supplement=True)
    db.close()


def test_dependent_source_must_be_deactivated_first():
    db, _, prior, packet = case()
    ident = prior['sources'][0][0]
    db.execute("insert into sources values ('child','lot','doc#p1','history',?,?,1)",
               (ORIGIN, json.dumps(sealed(packet))))
    with pytest.raises(ValueError, match='dependency'):
        check_activation(db, 'lot', 'doc#p1', ident, False)
    check_activation(db, 'lot', 'doc#p1', 'child', False)
    db.execute('update sources set active=0')
    with pytest.raises(ValueError, match='dependency'):
        check_activation(db, 'lot', 'doc#p1', 'child', True)
    db.close()


def test_ready_delta_rejects_reassigned_event_even_at_equal_count():
    db, doc, _, packet = case()
    after = apply_additions(doc, [sealed(packet)])
    entity = after['entities'][-1]
    result = dict(documents=[dict(pages=[after])])
    targets = {'doc#p1': [('2026-01-02', '17:00', 'U')]}
    original = dict(ready_projection=[], detail_projection=[], explorer_projection=[])
    updated = deepcopy(original)
    row = ['lot', 'doc#p1', entity['id'], json.dumps(entity['value'])]
    updated['ready_projection'].append(row)
    verify_delta('lot', original, updated, result, targets)
    row[1] = 'doc#p2'
    with pytest.raises(ValueError, match='ready_delta'):
        verify_delta('lot', original, updated, result, targets)
    db.close()


@pytest.mark.parametrize('failure', [None, 'state', 'backup', 'receipt', 'journal', 'drift'])
def test_supplement_transaction_rehearsal_and_selective_restore(tmp_path, monkeypatch, failure):
    from core.workspace import documentary_addition_admission as writer
    from core.workspace import documentary_supplement as supplements
    from core.workspace.projection import POLICY
    from core.workspace.store import Workspace

    ws = Workspace(tmp_path / 'fixture.sqlite')
    ws.initialize()
    _, doc, _, packet = case()
    proof = bundle(packet)
    ident = packet['supplements'][0]
    original = payload()
    original.pop('digest')
    original = sealed(dict(original, aliases=[['lot', 'doc#p1']]))
    entity, = doc['entities']
    with ws.transaction(write=True) as db:
        db.execute("update metadata set value=7 where key='revision'")
        db.execute("insert into lots values ('lot','{}','unused',?)", (POLICY,))
        db.execute("insert into documents values ('lot','doc',?)",
                   (json.dumps(dict(source_digest='a' * 64)),))
        db.execute("insert into pages values ('lot','doc#p1','doc',0,1,null,null,'{}')")
        db.execute("insert into sources values (?,'lot','doc#p1','history',?,?,1)",
                   (ident, ORIGIN, json.dumps(original)))
        db.execute("insert into ready_projection values ('lot','doc#p1',?,?)",
                   (entity['id'], json.dumps(entity['value'])))
        db.execute("insert into detail_projection values ('lot','doc#p1',?)",
                   (zlib.compress(json.dumps(dict(page=doc)).encode()),))
        db.execute("insert into explorer_projection(lot,ref,stage,payload) values "
                   "('lot','doc#p1','effective',?)",
                   (json.dumps(dict(history_scope='scoped_nonintersection')),))
        db.execute('create table if not exists canonical_review_history(lot,ref,status,digest,page,reasons)')
        db.execute("insert into canonical_review_history(lot,ref,status,digest,page,reasons) "
                   "values ('lot','doc#p1','SCOPED_INVENTORY_NONINTERSECTION_ONLY',?,1,'[]')",
                   ('a' * 64,))
        before = writer.snapshot(db, 'lot', 'doc')

    def compose(self, db, lot, doc):
        data = writer.replay.unpack(db.execute('select payload from detail_projection').fetchone()[0])
        latest = self._sources(db, lot, doc)[-1]['payload']
        return dict(documents=[dict(pages=[apply_additions(data['page'], [latest])])])

    def publish(ws, db, lot, after, targets, saved):
        new = after['documents'][0]['pages'][0]['entities'][-1]
        db.execute("insert into ready_projection values ('lot','doc#p1',?,?)",
                   (new['id'], json.dumps(new['value'])))
        if failure == 'state':
            db.execute("update explorer_projection set payload=json_set(payload,'$.page_state','READY')")

    monkeypatch.setattr(Workspace, '_compose', compose)
    monkeypatch.setattr(writer, 'publish_scoped', publish)
    monkeypatch.setattr(supplements, 'prepare_supplement', lambda *args, **kwargs: proof)
    dest = tmp_path / 'out'

    def apply(trial):
        output = None if failure in ('journal', 'drift') else dest
        return writer.apply_bundle(ws.path, proof, output, approve_digest=proof['digest'], trial=trial)

    if failure == 'state':
        with pytest.raises(ValueError, match='state_changed'):
            apply(True)
    else:
        assert apply(True)['status'] == 'TRIAL_VERIFIED'
    assert not dest.exists()
    with ws.transaction() as db:
        assert ws._revision(db) == 7 and writer.snapshot(db, 'lot', 'doc') == before
    if failure == 'state':
        return
    save = writer.write_json

    def faulty_write(path, data):
        if failure == 'receipt' and path.endswith('result.json'):
            raise OSError('receipt unavailable')
        save(path, {} if failure == 'backup' else data)

    monkeypatch.setattr(writer, 'write_json', faulty_write)
    if failure == 'backup':
        with pytest.raises(ValueError, match='backup_readback'):
            apply(False)
    else:
        if failure == 'receipt':
            with pytest.raises(RuntimeError, match='committed at revision 8'):
                apply(False)
        else:
            assert apply(False)['revision'] == 8
        with pytest.raises(ValueError, match='revision'):
            apply(True)
        if failure in ('journal', 'drift'):
            from core.workspace.documentary_supplement_journal import rollback_supplement
            assert not dest.exists()
            with ws.transaction(write=True) as db:
                entry = json.loads(db.execute('select detail from changes where revision=8').fetchone()[0])
                assert entry['added'] == 1 and 'before' not in entry and 'after' not in entry
                if failure == 'drift':
                    db.execute("update ready_projection set payload='{}'")
            with pytest.raises(ValueError, match='rollback_revision'):
                rollback_supplement(ws.path, 8, expected_revision=7)
            if failure == 'drift':
                with pytest.raises(ValueError, match='rollback_scope_changed'):
                    rollback_supplement(ws.path, 8, expected_revision=8)
                return
            assert rollback_supplement(ws.path, 8, expected_revision=8)['revision'] == 9
        else:
            assert writer.rollback(ws.path, dest / 'backup.json')['revision'] == 9
    with ws.transaction() as db:
        assert writer.snapshot(db, 'lot', 'doc') == before
        assert [x['id'] for x in writer.source_rows(db, 'lot', 'doc')] == [ident]
