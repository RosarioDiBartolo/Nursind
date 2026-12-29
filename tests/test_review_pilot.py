import json
import logging
import time

import pytest

from core.pipeline.progress import progress_operation
from core.tools import review_pilot
from core.tools.review_pilot_bindings import _proof
from core.tools.review_pilot_selection import select, physical_groups, density
from core.tools.review_history_inventory import historical_binding
from test_review_history_inventory import detached_fixture


def page(index, block='B2', **updates):
    return dict(dict(block=block,lot=block,sha=str(index),page=1,state='READY',
                     events=25,high=0,geometry=0,no_rows=False,signals=[],grid=False,
                     aliases=1,protected=[],hold=[],ratio=None,critical=False,medium=False),
                **updates)


def test_control_document_and_scoped_hold_are_disjoint():
    data = [page(i) for i in range(20)]
    data.extend([page(20, high=8, aliases=2),page(20, block='B1',aliases=2, protected=['HISTORY']),
                 page(21, high=4),page(21,page=2),page(22,high=30,hold=['UNCERTAIN'])])
    groups = list(physical_groups(data,'frozen'))
    pilot, sample = select(groups, seed='frozen', controls=10)
    keys = {g['id']:g['sha'] for g in groups}
    assert len(sample) == 10 and all(keys[r['id']] != '21' for r in sample)
    assert not {keys[r['id']] for r in sample} & {keys[r['id']] for r in pilot}
    assert [keys[p['id']] for p in pilot if p['quota']=='omissions'] == ['21']
    assert all(not p['dispatch'] for p in pilot + sample)
    assert select(groups[::-1],seed='frozen',controls=10) == (pilot, sample)


def test_zero_with_no_geometry_and_sparse_grid_are_separate_signals():
    pages = [page(i,series='A',month=f'2022-0{i}',grid=True,events=n)
             for i,n in enumerate([30,31,32,8,0],1)]
    density(pages)
    groups = list(physical_groups(pages,'seed'))
    assert groups[-1]['flags'][0] == 'P0'
    assert groups[-2]['flags'] == ['P2']


def test_large_verified_document_budget_only_after_seal(tmp_path):
    row, path = detached_fixture(tmp_path)
    import hashlib
    raw = path.read_bytes() + b' '*16_000_000
    path.write_bytes(raw)
    with pytest.raises(ValueError,match='seal_mismatch'):
        historical_binding(tmp_path,row)
    receipt = path.parents[1]/'.complete.json'
    data = json.loads(receipt.read_bytes())
    data['files']['docs/'+path.name] = hashlib.sha256(raw).hexdigest()
    receipt.write_text(json.dumps(data))
    assert historical_binding(tmp_path,row)[1]['document_sha256']==hashlib.sha256(raw).hexdigest()


def test_empty_review_never_proves_a_binding():
    assert _proof(dict(kind='review',payload={}),dict(gaps=[])) is None


def test_geometry_rotation_reuses_only_exact_archive(tmp_path):
    from core.pipeline.fingerprints import file_digest
    active = tmp_path / 'geo.sqlite'
    active.write_bytes(b'old')
    digest = file_digest(active)
    m = dict(revision=7, files=dict(geometry=dict(path=str(active),sha256=digest)))
    assert review_pilot.inputs(m)['geometry'] == active
    archive = tmp_path / '.geometry-gaps-history' / f'rev7-{digest}.sqlite'
    archive.parent.mkdir()
    archive.write_bytes(b'old')
    active.write_bytes(b'new')
    assert review_pilot.inputs(m)['geometry'] == archive
    archive.write_bytes(b'wrong')
    with pytest.raises(ValueError,match='archive_digest'):
        review_pilot.inputs(m)


@pytest.mark.parametrize('args',[[],['--verbose'],['--json']])
def test_cli_partial_and_failure_are_bounded(tmp_path,capsys,monkeypatch,args):
    manifest = tmp_path/'manifest.json'
    manifest.write_text('{}')
    def fake(data,out):
        return dict(status='PARTIAL',pilot=100,details=['example']*200)
    monkeypatch.setattr(review_pilot,'prepare',fake)
    argv=['--manifest',str(manifest),'--out',str(tmp_path/'draft'),*args]
    assert review_pilot.main(argv)==2
    stdout = capsys.readouterr().out
    if '--json' in args:
        assert len(json.loads(stdout)['details'])==200
    else:
        assert 'example' not in stdout and 'PARTIAL' in stdout and 'summary.json' in stdout
    manifest.write_text('{')
    assert review_pilot.main(argv)==1
    if '--json' in args:
        assert json.loads(capsys.readouterr().out)['status']=='FAILED'


def test_pilot_stall_and_partial_report(tmp_path,caplog,monkeypatch):
    caplog.set_level(logging.INFO)
    def slow(*args,**kwargs):
        return progress_operation(*args,interval=.02,**kwargs)
    monkeypatch.setattr(review_pilot,'progress_operation',slow)
    def stalled(_):
        time.sleep(.15)
        raise ValueError('bad_digest')
    monkeypatch.setattr(review_pilot,'inputs',stalled)
    with pytest.raises(ValueError,match='bad_digest'):
        review_pilot.prepare(dict(revision=1,seed='test'),tmp_path/'draft')
    assert 'heartbeat' in caplog.text and 'stato=failed' in caplog.text
    assert not (tmp_path/'draft').exists()
