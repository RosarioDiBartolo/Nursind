"""Synthetic trust roots only. Never release a production candidate."""
from copy import deepcopy
import json
import sqlite3
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace import automatic_split_proof as proof, automatic_split_copy as runner
from core.workspace.documentary_additions import apply_additions, sealed, verify
from core.workspace.documentary_split import replay_split
from core.workspace.store import Workspace
from test_documentary_split import fixture, source


def pack(page):
    return zlib.compress(json.dumps(dict(page=page)).encode())


@pytest.fixture
def case(monkeypatch, tmp_path):
    raw, base, data = fixture()
    # Give the five unrelated entries distinct positions outside the two rows.
    prior = base['payload']
    prior.pop('digest')
    for i, item in enumerate(prior['events'][1:]):
        item['pdf_anchor']['bbox'] = [.6, .1*i, .7, .1*i+.05]
    base = source(sealed(prior))
    before = apply_additions(raw, [base['payload']])
    data.update(prior=[base['id'],base['payload']['digest']], preimage=fingerprint(before))
    path = tmp_path / 'fixture.sqlite'
    db = sqlite3.connect(path)
    db.executescript("""
        create table metadata(key,value);
        insert into metadata values('revision',3506),('schema',1);
        create table changes(revision,action);
        insert into changes values(3506,'unrelated');
        create table lots(id);
        insert into lots values('lot');
        create table documents(lot,id,payload);
        create table pages(lot,doc,ref,number);
        insert into pages values('lot','doc','doc#p1',1);
        create table detached_sources(id,lot,generation,payload);
        create table sources(id primary key,lot,ref,kind,origin,payload,active);
        create table canonical_review_history(lot,ref,status,digest,page,reasons);
        create table parsed_entities(lot,ref);
        create table parsed_gaps(lot,ref);
        create table detail_projection(lot,ref,payload);
        create table document_projection(lot,doc);
        create table explorer_projection(lot,ref,stage,payload);
        create table ready_projection(lot,ref,entity_id,payload);
    """)
    db.execute("insert into documents values('lot','doc',?)", (json.dumps(dict(source_digest='a'*64)),))
    db.execute("insert into canonical_review_history values('lot','doc#p1',"
               "'SCOPED_INVENTORY_NONINTERSECTION_ONLY',?,1,'[]')", ('a'*64,))
    db.execute("insert into detail_projection values('lot','doc#p1',?)", (pack(before),))
    state = dict(page_state='REVIEW_REQUIRED', history_scope='scoped_nonintersection', manual_reviewed=False)
    db.execute("insert into explorer_projection values('lot','doc#p1','effective',?)", (json.dumps(state),))
    db.executemany("insert into ready_projection values('lot','doc#p1',?,'old')",
                   [(e['id'],) for e in before['entities']])
    Workspace(path)._add_source(db, 'lot', 'doc#p1', 'history', base['origin'], base['payload'])
    db.commit()
    data.pop('trial_only')
    packet = sealed(dict(data, page_ref='doc#p1', baseline_detail=fingerprint(dict(page=before))))
    scope = [proof.RULE, 'lot', 'doc#p1', 'a'*64, 1, packet['digest']]
    history = sealed(dict(scope=scope, interval=[3505,3506], timeline=proof.timeline(db,3506),
                          detached=proof.inventory(db), unresolved=[], intersections=[],
                          catalog='COMPLETE_INCLUDING_EXTERNAL'))
    visual = sealed(dict(scope=scope, decision='INDEPENDENT_PDF_CONFIRMED',
                         occurrences=[fingerprint(e) for e in packet['events']],
                         gap_proofs=fingerprint(packet['proofs'])))
    monkeypatch.setattr(proof, 'HISTORY_ROOTS', {history['digest']})
    monkeypatch.setattr(proof, 'VISUAL_ROOTS', {visual['digest']})
    request = sealed(dict(schema=proof.RULE, revision=3506, lot='lot', packet=packet,
                          visual=visual, history=history))
    yield path, db, request, raw, base, state
    db.close()


@pytest.mark.parametrize('sql', [
    'delete from changes', "update changes set action='new_peer'",
    "update metadata set value=3507 where key='revision'",
    "update sources set active=0", "update canonical_review_history set status='REVIEWED'",
    "insert into detached_sources values('x','other','g','{}')",
    "insert into pages values('lot','doc','other#p1',1)",
    "insert into canonical_review_history select 'other',ref,status,digest,page,reasons from canonical_review_history",
    "insert into sources values('new','lot','doc#p1','ai','ai','{}',0)",
])
def test_guard(case, sql):
    _, db, request, *_ = case
    proof.validate(db, request)
    db.execute(sql)
    with pytest.raises(ValueError):
        proof.validate(db, request)


def test_forgery_and_changed_page(case, monkeypatch):
    _, db, request, raw, *_ = case
    for field in ('HISTORY_ROOTS','VISUAL_ROOTS'):
        with monkeypatch.context() as ctx:
            ctx.setattr(proof, field, set())
            with pytest.raises(ValueError, match='unverified'):
                proof.validate(db, request)
    db.execute('update detail_projection set payload=?', (pack(raw),))
    with pytest.raises(ValueError, match='preimage_changed'):
        proof.validate(db, request)


def test_same_position_different_clock(case):
    _, db, request, *_ = case
    before = proof.local(db, request)
    events = deepcopy(request['packet']['events'])
    events[1]['pdf_anchor']['bbox'] = events[0]['pdf_anchor']['bbox']
    with pytest.raises(ValueError, match='position_conflict'):
        proof.distinct_positions(before, events)


@pytest.mark.parametrize('mutation', ['loss','duplicate','gap','replay'])
def test_exact_delta(case, mutation):
    _, db, request, raw, base, _ = case
    packet = proof.validate(db, request)
    before = proof.local(db, request)
    after = replay_split(raw, [base, source(packet)])
    assert proof.delta(before, after, packet) == ['a','b','c','d2','d3']
    if mutation == 'loss':
        after['entities'].pop(0)
    if mutation == 'duplicate':
        after['entities'].append(after['entities'][-1])
    if mutation == 'gap':
        after['gaps'][0]['status'] = 'OPEN'
    if mutation == 'replay':
        before = deepcopy(after)
    with pytest.raises(ValueError):
        proof.delta(before, after, packet)


@pytest.mark.parametrize('mode', [[], ['--verbose'], ['--json']])
def test_command_clone_replay_and_rollback(case, monkeypatch, tmp_path, capsys, mode):
    monkeypatch.syspath_prepend('src/scripts')
    import automatic_split_copy as cli
    path, db, request, raw, base, state = case
    # Stub projection plumbing only. Source insertion, split witnesses, guards,
    # row comparisons, transaction and rollback use SQLite and the real CLI.
    monkeypatch.setattr(Workspace, '_require_projection', lambda *_: None)

    def compose(ws, conn, lot, doc):
        rows = ws._sources(conn, lot, doc)
        return dict(documents=[dict(pages=[replay_split(raw, rows)])])

    def publish(ws, conn, lot, result, targets, saved):
        page = result['documents'][0]['pages'][0]
        conn.execute('update detail_projection set payload=?', (pack(page),))
        conn.execute('update explorer_projection set payload=?', (json.dumps(dict(state, events=8)),))
        conn.executemany("insert into ready_projection values('lot','doc#p1',?,'new')",
                         [(e['id'],) for e in page['entities'][-2:]])

    monkeypatch.setattr(Workspace, '_compose', compose)
    monkeypatch.setattr(runner, 'publish_scoped', publish)
    req = tmp_path / 'request.json'
    req.write_text(json.dumps(request))
    args = ['--workspace',str(path),'--request',str(req),*mode]
    for name in ('one','two'):
        out = tmp_path / name
        assert cli.main([*args,'--output',str(out)]) == 0
        result = json.loads((out/'result.json').read_bytes())
        verify(result)
        assert result['status'] == 'COPY_ROLLED_BACK' and result['simulated_added'] == 2
        assert result['closed_on_copy'] == ['a','b','c','d2','d3']
        output = capsys.readouterr().out
        assert json.loads(output) == result if mode == ['--json'] else output.startswith('COPY_ROLLED_BACK')
    assert db.execute('select count(*) from sources').fetchone()[0] == 1
    assert db.execute('select count(*) from ready_projection').fetchone()[0] == 6
    monkeypatch.setattr(proof, 'HISTORY_ROOTS', set())
    assert cli.main([*args,'--output',str(tmp_path/'hold')]) == 2
    assert 'history_unverified' in capsys.readouterr().out


def test_stalled_hold_and_trial_only(case, monkeypatch, tmp_path, caplog):
    import logging
    import time
    from functools import partial
    monkeypatch.syspath_prepend('src/scripts')
    import automatic_split_copy as cli
    path, db, request, *_ = case
    request.pop('digest')
    req = tmp_path / 'request.json'
    req.write_text(json.dumps(sealed(dict(request, trial_only=True))))
    original = runner.validate

    def waiting(*args):
        time.sleep(.15)
        return original(*args)

    monkeypatch.setattr(runner, 'validate', waiting)
    monkeypatch.setattr(cli, 'progress_operation', partial(cli.progress_operation, interval=.02))
    with caplog.at_level(logging.INFO):
        assert cli.main(['--workspace',str(path),'--request',str(req),'--output',str(tmp_path/'hold')]) == 2
    assert 'heartbeat' in caplog.text and 'stato=partial' in caplog.text
    assert json.loads((tmp_path/'hold/result.json').read_bytes())['reason'] == 'trial_only'
