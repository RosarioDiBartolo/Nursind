import shutil
import sqlite3
from pathlib import Path
from contextlib import closing
import pytest
from core.pipeline.progress import progress_operation
from core.tools.audit_snapshot import backup_db, junction, probe, revision, ro, runtime_manifest, snapshot_identity


def make_db(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute('pragma journal_mode=WAL')
        db.executescript("""
        create table metadata(key text primary key,value integer);
        insert into metadata values('revision',3505);
        create table pages(lot text,ref text,payload text,primary key(lot,ref));
        create table detail_projection(lot text,ref text,payload blob,primary key(lot,ref));
        create table documents(lot text,id text,payload text,primary key(lot,id));
        """)
        db.execute("insert into pages values('Blocco 1/test','ref','payload')")
        db.execute("insert into detail_projection values('Blocco 1/test','ref',?)",(b'raw',))
        db.execute("insert into documents values('Blocco 1/test','doc','document')")
        db.commit()


def test_pinned_sqlite_backup_and_no_overwrite(tmp_path):
    source=tmp_path/'source.sqlite'
    target=tmp_path/'snapshot.sqlite'
    make_db(source)
    with closing(ro(source)) as db:
        db.execute('begin')
        before=snapshot_identity(db)
        with closing(sqlite3.connect(source)) as writer:
            writer.execute("update metadata set value=3506")
            writer.execute("update detail_projection set payload=?",(b'changed',))
            writer.commit()
        assert revision(db)==3505
        with progress_operation('Test snapshot') as op:
            backup_db(db,target,before,geometry=False,op=op)
            with pytest.raises(ValueError,match='exists'):
                backup_db(db,target,before,geometry=False,op=op)
    with closing(ro(target)) as dst, closing(ro(source)) as latest:
        assert snapshot_identity(dst)==before
        assert revision(latest)==3506
        assert snapshot_identity(latest)!=before


def test_geometry_raw_sample_and_count(tmp_path):
    path=tmp_path/'geometry.sqlite'
    target=tmp_path/'copy.sqlite'
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
        create table metadata(key text primary key,value text);
        insert into metadata values('revision','3505');
        create table census(lot text,ref text,detail_sha text,primary key(lot,ref));
        create table candidate_pages(lot text,ref text,gaps text,primary key(lot,ref));
        insert into census values('Blocco 2-input/test','ref','sha');
        insert into candidate_pages values('Blocco 2-input/test','ref','[]');
        """)
        db.commit()
    with closing(ro(path)) as db,progress_operation('Test geometry') as op:
        db.execute('begin')
        before=snapshot_identity(db,geometry=True)
        backup_db(db,target,before,geometry=True,op=op)
    with closing(ro(target)) as dst:
        assert snapshot_identity(dst,geometry=True)==before
        assert before['counts']=={'census':1,'candidate_pages':1}


@pytest.mark.skipif(__import__('os').name!='nt',reason='Windows NTFS junction')
def test_junction_exact_path(tmp_path):
    real=(tmp_path/'real').resolve()
    real.mkdir()
    (real/'receipt.json').write_text('{}')
    target=tmp_path/'snapshot-link'
    junction(target,real)
    try:
        assert (target/'receipt.json').resolve()==real/'receipt.json'
        with pytest.raises(ValueError,match='invalid junction'):
            junction(target,real)
    finally:
        # Nonrecursive unlink of exact test junction only; target must survive.
        assert target.resolve()==real
        target.rmdir()
    assert (real/'receipt.json').is_file()


def test_frozen_src_import(tmp_path):
    src=Path(__file__).resolve().parents[1]/'src'
    frozen=tmp_path/'frozen-code/src'
    shutil.copytree(src,frozen,ignore=shutil.ignore_patterns('__pycache__','*.pyc','*.pyo'))
    assert runtime_manifest(frozen)==runtime_manifest(src)
    assert probe(frozen)==probe(src)
