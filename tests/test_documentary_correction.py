"""Synthetic SQLite receipt, correction and rollback tests plus optional private cases."""
import json
import os
import sqlite3
from contextlib import contextmanager, closing
from datetime import date
from pathlib import Path

import pytest

from core.integration.revision_engine import apply_revisions
from core.integration.catalog import page_catalog
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.semantic.convert import build_page
from core.workspace import canonical_page_state, documentary_correction, store
from core.workspace.documentary_addition_storage import clone_document
from core.workspace.documentary_additions import sealed
from core.workspace.documentary_correction import (
    _guard, _load, _detail, apply_correction, apply_native_correction, prepare_native_correction,
    rollback_correction,
)
from core.workspace.documentary_correction_proof import native_bundle, revisions
from core.workspace.saved_coverage import native_proposals
from core.workspace.store import Workspace
from tests.test_structural_engines import document
from tests.test_punch_column_geometry import _parse


def example():
    entity = dict(id='one', type='event', page_ref='r', provenance={'origin': 'parser'},
                  anchor={'boxes': [[.1, .2, .3, .4]]},
                  value=dict(event_kind='U', event_time_hhmm='14:20', event_ts='2020-06-02 14:20:00'))
    page = dict(page_ref='r', page_record={'page_no': 1}, entities=[entity], gaps=[])
    action = dict(target_id='one', expected_entity=fingerprint(entity), old=['2020-06-02', '14:20', 'U'],
                  position=0, proof='printed_date_or_time', reason='Verified printed minutes')
    bundle = dict(source_digest='a'*64, ref='r', page=1, before_sha=fingerprint(page),
                  actions=[action], digest='b'*64,
                  printed=[dict(literal=['2020-06-02', '14:25', 'U'], bbox=[.1, .2, .3, .4])])
    return bundle, page, dict(page=dict(source_digest='a'*64), revision='v')


def test_machine_time_correction_preserves_original():
    b, page, view = example()
    entry, = revisions(b, page, view)
    result, statuses = apply_revisions(page, [dict(entry, status='active')], [], view)
    assert statuses[0]['status'] == 'active'
    event = result['entities'][0]
    assert event['value']['event_ts'] == '2020-06-02 14:25:00'
    assert event['base_value'] == page['entities'][0]['value']
    assert event['attribute_provenance']['time']['origin'] == 'documentary_verified'


@pytest.mark.parametrize('case', ['anchor', 'old', 'origin', 'keeper', 'direction', 'repeat', 'prior'])
def test_reject_unproved_revision(case):
    b, page, view = example()
    action = b['actions'][0]
    if case == 'anchor':
        b['printed'][0]['bbox'] = [.5, .2, .7, .4]
    if case == 'old':
        action['old'][1] = '14:23'
    if case == 'origin':
        page['entities'][0]['provenance']['origin'] = 'manual_integration'
        action['expected_entity'] = fingerprint(page['entities'][0])
        b['before_sha'] = fingerprint(page)
    if case == 'keeper':
        action.update(keeper_id='absent', proof='same_printed_occurrence')
    if case == 'direction':
        b['printed'][0]['literal'][2] = 'E'
    if case == 'repeat':
        b['printed'].append(dict(b['printed'][0], bbox=[.5, .2, .7, .4]))
    if case == 'prior':
        action['expected_entity'] = 'changed'
    with pytest.raises(ValueError):
        list(revisions(b, page, view))


@pytest.mark.parametrize('index', range(8))
def test_register_clone(tmp_path, index, monkeypatch):
    folder = os.environ.get('NURSIND_CORRECTION_CASES')
    if not folder:
        pytest.skip('External private correction cases not configured')
    root = Path(folder)
    case = json.loads((root / 'cases.json').read_bytes())[index]
    bundle = json.loads((root / case['receipt']).read_bytes())
    pdf = Path(case['pdf'])
    doc = bundle['ref'].rsplit('#p', 1)[0]
    lot = bundle['lot']
    dest = tmp_path / 'scope.sqlite'
    clone_document(Path(case['workspace']), dest, lot, doc)
    ws = Workspace(dest)

    def state():
        with ws.transaction() as db:
            return ws._revision(db), _guard(ws, db, lot, doc)

    rev, original = state()

    def apply(b=bundle, digest=case['digest']):
        return apply_correction(dest, b, pdf, evidence=root / case['evidence'],
                                approved_digest=digest, expected=rev)

    if case['hold']:
        with pytest.raises(ValueError, match='protected_repetition'):
            apply()
        assert state() == (rev, original)
        return
    with pytest.raises(ValueError, match='approval'):
        apply(digest='bad')
    if case.get('fault_test'):
        with monkeypatch.context() as change:
            publish = Workspace._project

            def fail(*args):
                publish(*args)
                raise RuntimeError('injected failure')

            change.setattr(Workspace, '_project', fail)
            with pytest.raises(RuntimeError, match='injected failure'):
                apply()
        assert state() == (rev, original)
    result = apply()
    assert result['status'] == 'APPLIED' and result['page_state'] == 'READY'
    assert result['count'] == len(bundle['actions'])
    assert apply()['status'] == 'UNCHANGED'
    assert state()[0] == rev + 1
    with pytest.raises(ValueError):
        rollback_correction(dest, case['digest'], expected=rev)
    assert rollback_correction(dest, case['digest'], expected=rev + 1)['status'] == 'ROLLED_BACK'
    assert rollback_correction(dest, case['digest'], expected=rev + 1)['status'] == 'UNCHANGED'
    assert state() == (rev + 2, original)


def _native_page(ident, number, parser):
    rows = [[(10, "GG"), (65, "Timbrature"), (160, "Mensa"), (220, "Giustificativi")]]
    for day in range(1, 31):
        weekday = ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[date(2024, 6, day).weekday()]
        row = [(10, f"{day:02d}"), (28, weekday)]
        if day == 17:
            row.extend([(70, "E08:00"), (110, "U14:00")])
        rows.append(row)
        if day == 17:
            rows.append([(70, "E14:14"), (110, "U15:02")])
    source = document(rows)
    sha = fingerprint(ident)
    source['extraction'] = {'source_sha256': sha}
    layout = source["layout"]["pages"][0]
    layout['page_no'] = number
    source['document'].pop('page_count')
    for line in layout["lines"]:
        for k in line["word_indices"]:
            layout["words"][k]["line_id"] = line["line_id"]
    events, record = _parse(source)
    evidence = record.pop('_evidence')
    evidence['signals']['native_text'] = True
    record.update(page_ref=f'{ident}#p{number}', source_doc_json=ident, source_digest=sha,
                  source_employee='synthetic', source_employee_id='staff', source_file_id=ident,
                  parser_run={k: parser[k] for k in ('parser_version', 'parser_fingerprint', 'run_id')})
    # Recreate the historical parser assigning 14 from E14:14 on the wrapped line.
    for linked in evidence['row_dates']:
        if linked['line_id'] == 'p1_l19':
            linked.update(day=14, date='2024-06-14', dow='VE')
    for e in events:
        if e['event_time_hhmm'] in ('14:14', '15:02'):
            e['event_ts'] = '2024-06-14' + e['event_ts'][10:]
            e['dow'] = calendar_dow(date(2024, 6, 14))
    view = page_catalog(record, evidence, events, layout['lines'])
    page = build_page(record, evidence, events, layout, parser, view)
    page['integration_context'] = dict(view, spatial_context=layout)
    return page


def _memory_db(db):
    db.row_factory = sqlite3.Row
    db.executescript(Path(store.__file__).with_name('schema.sql').read_text(encoding='utf-8'))
    db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (canonical_page_state.POLICY,))
    db.execute("CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons)")
    descriptor = dict(parser_version='1.1.5', code_fingerprint='a' * 64, calendar_year=2024, engines=[])
    parser = dict(descriptor, config={}, parser_fingerprint=fingerprint([descriptor, {}]),
                  run_id='test', status='complete')
    docs = [dict(document_id=ident, source_digest=fingerprint(ident),
                 pages=[_native_page(ident, n, parser) for n in (1, 2)])
            for ident in ('synthetic', 'other')]
    manifest = dict(parser=parser, document_hashes={d['document_id']: fingerprint(d) for d in docs},
                    generation='g', parser_revision='r', storage='sqlite')
    db.execute('INSERT INTO lots VALUES(?,?,?,?)', ('lot', store.dump(manifest), 'unused', store.POLICY))
    ws = Workspace(':memory:')
    ws._insert_baseline(db, 'lot', docs)
    for doc in docs:
        ws._project(db, 'lot', ws._compose(db, 'lot', doc=doc['document_id']))
    for ref, raw in db.execute("SELECT ref,payload FROM explorer_projection WHERE stage='effective'").fetchall():
        state = json.loads(raw)
        state.update(page_state='READY', page_state_reason='published_delivery', published_delivery=True)
        db.execute("UPDATE explorer_projection SET payload=? WHERE stage='effective' AND ref=?",
                   (store.dump(state), ref))
    db.commit()
    return ws

@pytest.fixture
def native_workspace(monkeypatch):
    with closing(sqlite3.connect(':memory:')) as db:
        ws = _memory_db(db)

        @contextmanager
        def transaction(self, *, write=False):
            with db:
                db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                yield db

        monkeypatch.setattr(Workspace, 'transaction', transaction)
        yield ws, db


def _prepare(ws, doc='synthetic', rev=0):
    return prepare_native_correction(ws.path, 'lot', f'{doc}#p1', expected=rev)


def _apply_native(ws, receipt, rev):
    return apply_native_correction(ws.path, receipt, approved_digest=receipt['digest'], expected=rev)


def test_native_persisted_receipt_and_selective_rollback(native_workspace, caplog):
    ws, db = native_workspace
    caplog.set_level('INFO')
    original = _guard(ws, db, 'lot', 'synthetic')
    first = json.loads(store.dump(_prepare(ws)))
    assert len(first['actions']) == 2 and 'visual_verified' not in first
    assert _guard(ws, db, 'lot', 'synthetic') == original
    report = _apply_native(ws, first, 0)
    assert report == dict(status='APPLIED', count=2, revision=1, page_state='READY')
    assert _apply_native(ws, first, 1)['status'] == 'UNCHANGED'
    target = _detail(db, 'lot', first['ref'])
    entities = {e['id']: e for e in target['entities']}
    for action in first['actions']:
        changed = entities[action['target_id']]
        assert changed['value']['event_ts'][:10] == '2024-06-17'
        assert changed['base_value']['event_ts'][:10] == '2024-06-14'
        assert changed['parent_id'] == changed['value']['daily_row_id'] == action['row_id']
        assert changed['value']['dow'] == calendar_dow(date(2024, 6, 17))
    second = _prepare(ws, 'other', 1)
    assert _apply_native(ws, second, 1)['revision'] == 2
    preserved = _guard(ws, db, 'lot', 'other')
    assert rollback_correction(ws.path, first['digest'], expected=2)['status'] == 'ROLLED_BACK'
    assert _guard(ws, db, 'lot', 'synthetic') == original
    assert _guard(ws, db, 'lot', 'other') == preserved
    assert rollback_correction(ws.path, first['digest'], expected=3)['status'] == 'UNCHANGED'
    assert _load(db, first['digest'])['rolled_back'] == 3
    assert db.execute('SELECT count(*) FROM changes').fetchone()[0] == 3
    with pytest.raises(ValueError, match='already_reverted'):
        _apply_native(ws, first, 3)
    assert 'PREPARED changes=2' in caplog.text and 'APPLIED changes=2' in caplog.text
    assert 'ROLLED_BACK' in caplog.text


@pytest.mark.parametrize('case', ['alias', 'sibling_source', 'stale', 'tamper', 'approval', 'mixed'])
def test_native_receipt_rechecks_the_current_document(native_workspace, case):
    ws, db = native_workspace
    bundle = _prepare(ws)
    with db:
        if case == 'alias':
            db.execute("UPDATE documents SET payload=json_set(payload,'$.source_digest',?) WHERE id='other'",
                       (bundle['source_digest'],))
        if case == 'sibling_source':
            ws._add_source(db, 'lot', 'synthetic#p2', 'history', 'manual', {}, active=False)
        if case == 'stale':
            ws._record(db, 'other', 'lot')
        if case == 'tamper':
            bundle['actions'][0]['row_id'] = 'incorrect'
            bundle.pop('digest')
            bundle = sealed(bundle)
        if case == 'mixed':
            desc = dict(parser_version='1.1.6', code_fingerprint='a' * 64, calendar_year=2024, engines=[])
            db.execute("""UPDATE lots SET manifest=json_set(manifest,
                '$.parser.parser_version', '1.1.6', '$.parser.parser_fingerprint', ?)""",
                       (fingerprint([desc, {}]),))
    original = _guard(ws, db, 'lot', 'synthetic')
    with pytest.raises(ValueError):
        apply_native_correction(ws.path, bundle, approved_digest='wrong' if case == 'approval'
                                else bundle['digest'], expected=0)
    assert _guard(ws, db, 'lot', 'synthetic') == original
    assert _load(db, bundle['digest']) is None


def test_native_conflicting_sibling_prevents_rollback(native_workspace):
    ws, db = native_workspace
    bundle = _prepare(ws)
    _apply_native(ws, bundle, 0)
    with db:
        ws._add_source(db, 'lot', 'synthetic#p2', 'history', 'manual', {}, active=False)
    current = _guard(ws, db, 'lot', 'synthetic')
    with pytest.raises(ValueError, match='changed_since_apply'):
        rollback_correction(ws.path, bundle['digest'], expected=1)
    assert _guard(ws, db, 'lot', 'synthetic') == current


def test_native_rollback_on_publish_failure(native_workspace, monkeypatch, caplog):
    ws, db = native_workspace
    bundle = _prepare(ws)
    before = _guard(ws, db, 'lot', 'synthetic')
    original = Workspace._write_projection
    calls = []

    def interrupted(*args):
        original(*args)
        calls.append(True)
        if len(calls) == 2:
            raise RuntimeError('publish failure after successful rehearsal')

    monkeypatch.setattr(Workspace, '_write_projection', interrupted)
    with pytest.raises(RuntimeError, match='publish failure'):
        _apply_native(ws, bundle, 0)
    assert ws._revision(db) == 0 and _guard(ws, db, 'lot', 'synthetic') == before
    assert _load(db, bundle['digest']) is None
    assert any(r.levelname == 'ERROR' for r in caplog.records)


def test_native_rehearsal_must_restore_before_publication(native_workspace, monkeypatch):
    ws, db = native_workspace
    bundle = _prepare(ws)

    def broken_restore(*args):
        raise RuntimeError('restoration unavailable')

    monkeypatch.setattr(documentary_correction, 'restore', broken_restore)
    with pytest.raises(RuntimeError, match='restoration unavailable'):
        _apply_native(ws, bundle, 0)
    assert ws._revision(db) == 0 and _guard(ws, db, 'lot', 'synthetic') == bundle['guard']
    assert _load(db, bundle['digest']) is None


@pytest.mark.parametrize('case', ['hour', 'bounds', 'row', 'date', 'position'])
def test_native_rejects_unproven_continuation(native_workspace, case):
    ws, db = native_workspace
    page = _detail(db, 'lot', 'synthetic#p1')
    parser = ws._baseline(db, 'lot', 'synthetic')[1]['parser']
    events = [e for e in page['entities'] if e['type'] == 'event']
    changes = native_proposals(page, events, verify_bound=True, whole_month=True)['changes']
    target = next(e for e in events if e['id'] == changes[0]['target'])
    day = next(e for e in page['entities'] if e['type'] == 'date' and e['value']['day'] == 17)
    if case == 'hour':
        changes[0]['before'] = ('2024-06-13', 'E', '14:14')
    if case == 'bounds':
        target['anchor']['boxes'][0][0] += .005
    if case == 'row':
        target['value']['source_line_id'] = 'wrong'
    if case == 'date':
        day['value']['weekday_mismatch'] = True
    if case == 'position':
        day['anchor']['word_indices'] = [0, 1]
    with pytest.raises(ValueError, match='native_'):
        native_bundle('lot', page, changes, parser, 'guard')
