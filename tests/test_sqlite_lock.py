import sqlite3
import threading
import time
import pytest
from core.pipeline.sqlite_lock import begin_immediate, is_busy


def test_writer_waits_then_acquires_without_replaying(tmp_path):
    path=tmp_path/'lock.sqlite'
    held=sqlite3.connect(path, timeout=0, check_same_thread=False)
    held.execute('CREATE TABLE data(value INTEGER)')
    held.execute('BEGIN IMMEDIATE')
    held.execute('INSERT INTO data VALUES(1)')
    release=threading.Timer(.15,held.commit)
    release.start()
    try:
        with sqlite3.connect(path,timeout=0) as writer:
            waits=[]
            begin_immediate(writer,max_wait=2,interval=.02,on_wait=waits.append)
            assert waits and writer.in_transaction
            writer.execute('INSERT INTO data VALUES(2)')
        assert held.execute('SELECT value FROM data ORDER BY value').fetchall()==[(1,),(2,)]
    finally:
        release.join()
        held.close()


def test_writer_timeout_is_bounded_and_no_transaction(tmp_path):
    path=tmp_path/'lock.sqlite'
    with sqlite3.connect(path,timeout=0) as held:
        held.execute('BEGIN IMMEDIATE')
        with sqlite3.connect(path,timeout=0) as other:
            started=time.monotonic()
            with pytest.raises(sqlite3.OperationalError) as err:
                begin_immediate(other,max_wait=.12,interval=.02)
            assert is_busy(err.value) and not other.in_transaction
            assert time.monotonic()-started<1.0


def test_other_errors_never_retry():
    assert not is_busy(sqlite3.OperationalError('no such table'))
    with sqlite3.connect(':memory:') as db:
        db.execute('BEGIN IMMEDIATE')
        with pytest.raises(ValueError):
            begin_immediate(db)
