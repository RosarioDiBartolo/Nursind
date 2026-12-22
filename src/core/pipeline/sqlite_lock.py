"""Bounded acquisition retry for SQLite writers; never replay a transaction."""
import sqlite3
import time


def is_busy(error):
    if not isinstance(error, sqlite3.OperationalError):
        return False
    code = getattr(error, 'sqlite_errorcode', None)
    if isinstance(code, int):
        return (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    return 'database is locked' in str(error).lower() or 'database table is locked' in str(error).lower()


def begin_immediate(db, *, max_wait=180, interval=0.25, on_wait=None):
    """Retry only lock acquisition, before any changes can be made.

    Callers own the transaction, revision checks and commit/rollback. A busy
    error after BEGIN is not retried. Callers may set a short busy_timeout on
    the connection, otherwise an individual attempt can wait that long.
    """
    if db.in_transaction:
        raise ValueError('Writer acquisition requires no active transaction')
    started=time.monotonic()
    notified=-15.0
    while True:
        try:
            db.execute('BEGIN IMMEDIATE')
            return
        except sqlite3.OperationalError as exc:
            if not is_busy(exc) or db.in_transaction:
                raise
            elapsed=time.monotonic()-started
            if elapsed>=max_wait:
                raise
            if on_wait and elapsed-notified>=15:
                on_wait(elapsed)
                notified=elapsed
            time.sleep(min(interval,max(0,max_wait-elapsed)))
