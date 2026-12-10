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
            error TEXT, retry_count INTEGER NOT NULL DEFAULT 0)""")
        # Existing operational queues are migrated in place, without losing URLs.
        columns = {row["name"] for row in self.db.execute("PRAGMA table_info(batches)")}
        if "retry_count" not in columns:
            self.db.execute("ALTER TABLE batches ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0")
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
            self.db.execute("""UPDATE batches SET state=?,error=?,next_check_at=?,
                retry_count=CASE WHEN ?='COLLECTED' THEN 0 ELSE retry_count END
                WHERE batch_id=?""", (state, error, next_check, state, key))

    def schedule_retry(self, key, *, error, interval, state="UNCERTAIN"):
        """Persist a bounded exponential backoff; never make a chat sendable again."""
        with self.db:
            row = self.db.execute("SELECT retry_count FROM batches WHERE batch_id=?",
                                  (key,)).fetchone()
            if row is None:
                raise KeyError(key)
            count = row["retry_count"] + 1
            delay = min(max(300, interval), interval * (2 ** min(count - 1, 10)))
            self.db.execute("""UPDATE batches SET state=?,error=?,next_check_at=?,retry_count=?
                WHERE batch_id=?""", (state, error, time.time() + delay, count, key))
        return delay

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
                next_check_at=?,error=NULL,retry_count=0 WHERE batch_id=?""",
                (url, now, now + delay, key))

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
                next_check_at=NULL,error=NULL,retry_count=0 WHERE name=? AND state='UNCERTAIN'
                AND chat_url IS NULL""", (name,)).rowcount
            if changed != 1:
                raise ValueError("Retry ammesso solo per batch UNCERTAIN senza URL")

    @staticmethod
    def _watch_states(download_enabled):
        return ("RUNNING", "UNCERTAIN", "READY") if download_enabled else ("RUNNING", "UNCERTAIN")

    def watch_outstanding(self, *, download_enabled):
        """Uncollected chats, including future retries and work reserved by other workers."""
        states = self._watch_states(download_enabled) + ("CHECKING",)
        if download_enabled:
            states += ("DOWNLOAD_QUEUED", "DOWNLOADING")
        return any(row["chat_url"] and row["state"] in states
                   and not (row["error"] or "").startswith("local_csv:")
                   for row in self.rows())

    def claim(self, *, dispatch=True, check=True, max_inflight=0, now=None,
              download_enabled=False):
        """Reserve one action atomically. Zero means no local generation limit."""
        now = time.time() if now is None else now
        if max_inflight < 0:
            raise ValueError("max_inflight must be non-negative")
        states = self._watch_states(download_enabled)
        placeholders = ",".join("?" for _ in states)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if check:
                row = self.db.execute(
                    "SELECT * FROM batches WHERE chat_url IS NOT NULL "
                    "AND state IN (" + placeholders + ") "
                    "AND (next_check_at IS NULL OR next_check_at<=?) "
                    "AND COALESCE(error,'') NOT LIKE 'local_csv:%' "
                    "ORDER BY COALESCE(next_check_at,0),rowid LIMIT 1",
                    (*states, now)).fetchone()
                if row:
                    self.db.execute("""UPDATE batches SET state='CHECKING',checks=checks+1
                        WHERE batch_id=?""", (row["batch_id"],))
                    return "check", dict(row)
            if not dispatch:
                return None
            if max_inflight:
                # A known-ready CSV and its transfer no longer occupy a generation
                # slot. Unconfirmed sends still count conservatively.
                active = self.db.execute("""SELECT count(*) FROM batches
                    WHERE state IN ('DISPATCHING','RUNNING','CHECKING')
                    OR (state='UNCERTAIN' AND COALESCE(error,'') NOT LIKE 'download:%')
                    """).fetchone()[0]
                if active >= max_inflight:
                    return None
            row = self.db.execute("""SELECT * FROM batches WHERE state='PENDING'
                AND chat_url IS NULL ORDER BY rowid LIMIT 1""").fetchone()
            if row:
                self.db.execute("""UPDATE batches SET state='DISPATCHING',attempts=attempts+1
                    WHERE batch_id=?""", (row["batch_id"],))
                return "dispatch", dict(row)
        return None

    @staticmethod
    def _summary(path, rows):
        counts = {}
        for row in rows:
            counts[row["state"]] = counts.get(row["state"], 0) + 1
        return dict(total=len(rows), counts=counts, database=str(path), batches=rows)

    def summary(self):
        return self._summary(self.path, self.rows())

    @classmethod
    def read_summary(cls, path):
        """Read a live WAL snapshot without recovery, synchronization or a writer lease."""
        path = Path(path)
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            db.row_factory = sqlite3.Row
            rows = [dict(row) for row in db.execute("SELECT * FROM batches ORDER BY rowid")]
            return cls._summary(path, rows)
        finally:
            db.close()
