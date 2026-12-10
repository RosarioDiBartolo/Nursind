"""Durable, single-coordinator queue for one lot."""
import sqlite3
import time
from pathlib import Path

from core.integration.distributed import status
from core.pipeline.fingerprints import file_digest


class Queue:
    def __init__(self, path):
        self.path = Path(path)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS batches (
            batch_id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, zip_path TEXT NOT NULL,
            csv_path TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL,
            chat_url TEXT UNIQUE, submitted_at REAL, next_check_at REAL,
            attempts INTEGER NOT NULL DEFAULT 0, checks INTEGER NOT NULL DEFAULT 0,
            error TEXT)""")
        self.db.commit()

    def close(self):
        self.db.close()

    def rows(self):
        return [dict(row) for row in self.db.execute("SELECT * FROM batches ORDER BY rowid")]

    def sync(self, run, lot):
        batches = status(run, lot=lot)["batches"]
        ids = {b["batch_id"] for b in batches}
        if any(row["batch_id"] not in ids for row in self.rows()):
            raise ValueError("Batch precedentemente registrato non più presente; verificare il lotto")
        with self.db:
            for batch in batches:
                path = Path(batch["zip"])
                if not path.is_file() or path.resolve() != path:
                    raise ValueError(f"ZIP pubblicato mancante o non sicuro: {batch['name']}")
                digest = file_digest(path)
                old = self.db.execute("SELECT digest FROM batches WHERE batch_id=?",
                                      (batch["batch_id"],)).fetchone()
                if old and old["digest"] != digest:
                    raise ValueError(f"ZIP modificato: {batch['name']}")
                self.db.execute("""INSERT OR IGNORE INTO batches
                    (batch_id,name,zip_path,csv_path,digest,state) VALUES (?,?,?,?,?,'PENDING')""",
                    (batch["batch_id"], batch["name"], str(path), str(path.with_suffix(".csv")),
                     digest))
        return len(batches)

    def recover(self):
        with self.db:
            self.db.execute("""UPDATE batches SET state='UNCERTAIN', error='interrupted_dispatch'
                WHERE state='DISPATCHING'""")
            self.db.execute("""UPDATE batches SET state='READY'
                WHERE state='DOWNLOAD_QUEUED'""")
            self.db.execute("""UPDATE batches SET state='UNCERTAIN',error='download:interrupted'
                WHERE state='DOWNLOADING'""")
            self.db.execute("""UPDATE batches SET state='RUNNING', next_check_at=?
                WHERE state='CHECKING'""", (time.time(),))

    def mark(self, key, state, *, error=None, next_check=None):
        with self.db:
            self.db.execute("""UPDATE batches SET state=?,error=?,next_check_at=?
                WHERE batch_id=?""", (state, error, next_check, key))

    def record_url(self, key, url):
        """Persist the conversation immediately; never make it eligible for resend."""
        with self.db:
            changed = self.db.execute("""UPDATE batches SET chat_url=?
                WHERE batch_id=? AND state='DISPATCHING'
                AND (chat_url IS NULL OR chat_url=?)""", (url, key, url)).rowcount
            if changed != 1:
                raise ValueError("Impossibile registrare l'URL del batch")

    def submitted(self, key, url, delay):
        now = time.time()
        with self.db:
            self.db.execute("""UPDATE batches SET state='RUNNING',chat_url=?,submitted_at=?,
                next_check_at=?,error=NULL WHERE batch_id=?""", (url, now, now + delay, key))

    def attach(self, name, url):
        row = self.db.execute("SELECT * FROM batches WHERE name=?", (name,)).fetchone()
        if row is None or row["state"] not in ("PENDING", "UNCERTAIN", "RUNNING"):
            raise ValueError("Batch non associabile; verificare lo stato")
        if row["chat_url"] and row["chat_url"] != url:
            raise ValueError("Conversazione già associata a questo batch")
        self.submitted(row["batch_id"], url, 0)

    def retry_unsent(self, name):
        """Operator explicitly verified that no conversation was submitted."""
        with self.db:
            changed = self.db.execute("""UPDATE batches SET state='PENDING',
                next_check_at=NULL,error=NULL WHERE name=? AND state='UNCERTAIN'
                AND chat_url IS NULL""", (name,)).rowcount
            if changed != 1:
                raise ValueError("Retry ammesso solo per batch UNCERTAIN senza URL")

    def resume_ready(self):
        """Recheck previously recognized output once per authorized download run."""
        with self.db:
            return self.db.execute("""UPDATE batches SET state='RUNNING',
                next_check_at=?,error=NULL WHERE state='READY' AND chat_url IS NOT NULL""",
                (time.time(),)).rowcount

    def resume_failed_downloads(self):
        """Explicit operator retry; old check errors require fresh CSV evidence."""
        with self.db:
            rows = self.db.execute("""SELECT batch_id FROM batches
                WHERE chat_url IS NOT NULL AND (
                    state='READY' OR
                    (state='UNCERTAIN' AND (error LIKE 'check:%' OR error LIKE 'download:%')) OR
                    (state='RUNNING' AND error='download_retry')
                )""").fetchall()
            keys = {row["batch_id"] for row in rows}
            self.db.executemany("""UPDATE batches SET state='RUNNING',
                next_check_at=?,error='download_retry' WHERE batch_id=?""",
                [(time.time(), key) for key in sorted(keys)])
        return keys

    def claim(self, *, dispatch=True, check=True, max_inflight=10, now=None, only=None):
        now = time.time() if now is None else now
        if only is not None:
            dispatch = False
            if not only:
                return None
        scope = sorted(only) if only is not None else []
        # The scoped recovery path never claims PENDING or unrelated RUNNING rows.
        predicate = (" AND batch_id IN (" + ",".join("?" for _ in scope) + ")"
                     if scope else "")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if check:
                row = self.db.execute("""SELECT * FROM batches WHERE state='RUNNING'
                    AND next_check_at<=?""" + predicate +
                    " ORDER BY next_check_at,rowid LIMIT 1", (now, *scope)).fetchone()
                if row:
                    self.db.execute("""UPDATE batches SET state='CHECKING',checks=checks+1
                        WHERE batch_id=?""", (row["batch_id"],))
                    return "check", dict(row)
            if not dispatch:
                return None
            active = self.db.execute("""SELECT count(*) FROM batches
                WHERE state IN ('DISPATCHING','RUNNING','CHECKING','UNCERTAIN','DOWNLOAD_QUEUED','DOWNLOADING')""").fetchone()[0]
            if active >= max_inflight:
                return None
            row = self.db.execute("""SELECT * FROM batches WHERE state='PENDING'
                ORDER BY rowid LIMIT 1""").fetchone()
            if row:
                self.db.execute("""UPDATE batches SET state='DISPATCHING',attempts=attempts+1
                    WHERE batch_id=?""", (row["batch_id"],))
                return "dispatch", dict(row)
        return None

    def summary(self):
        rows = self.rows()
        counts = {}
        for row in rows:
            counts[row["state"]] = counts.get(row["state"], 0) + 1
        return dict(total=len(rows), counts=counts, database=str(self.path), batches=rows)
