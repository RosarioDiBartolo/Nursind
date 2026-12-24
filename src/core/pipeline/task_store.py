"""Single-coordinator SQLite task journal; workers publish files, never DB rows."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import time

from core.pipeline.fingerprints import file_digest


def artifacts_valid(receipts):
    return all(file_digest(item["artifact"]) == item["sha256"] for item in receipts)


def published_artifact_valid(database, artifact, *, allow_relocated=False):
    if not Path(database).is_file():
        return False
    db = None
    try:
        db = sqlite3.connect(database)
        row = db.execute("SELECT digest FROM tasks WHERE artifact=? AND state='completed' "
                         "ORDER BY updated DESC LIMIT 1", (str(artifact),)).fetchone()
        digest = file_digest(artifact)
        if row is not None:
            return row[0] == digest
        if not allow_relocated:
            return False
        # The journal moved with its lot. Authenticate the same relative
        # document and digest from an assembled receipt, never read the old path.
        root = Path(database).resolve().parent.parent
        relative = Path(artifact).resolve().relative_to(root)
        suffix = (root.parent.name, root.name, *relative.parts)
        candidates = db.execute("SELECT artifact FROM tasks WHERE kind='assemble' "
                                "AND state='completed' AND digest=?", (digest,))
        return any(old and Path(old).parts[-len(suffix):] == suffix for old, in candidates)
    except (OSError, ValueError, sqlite3.Error):
        return False
    finally:
        if db is not None:
            db.close()


@contextmanager
def run_lease(path):
    """OS lock survives no process crash and prevents two writers to one run."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        if path.stat().st_size == 0:
            handle.write(b"0")
        handle.flush()
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            lock = lambda: msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            unlock = lambda: (handle.seek(0), msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1))
        else:
            import fcntl
            lock = lambda: fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            unlock = lambda: fcntl.flock(handle, fcntl.LOCK_UN)
        try:
            lock()
        except OSError as exc:
            raise RuntimeError("Another extraction coordinator is using this output directory") from exc
        try:
            yield
        finally:
            unlock()


class TaskStore:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("BEGIN IMMEDIATE")
        self.db.execute("""CREATE TABLE IF NOT EXISTS tasks (
            task_id TEXT PRIMARY KEY, kind TEXT NOT NULL, dependencies TEXT NOT NULL,
            inputs TEXT NOT NULL, state TEXT NOT NULL, result TEXT,
            artifact TEXT, digest TEXT, attempts INTEGER NOT NULL DEFAULT 0,
            error TEXT, updated REAL NOT NULL, identity_json TEXT)""")
        if "identity_json" not in {row[1] for row in self.db.execute("PRAGMA table_info(tasks)")}:
            self.db.execute("ALTER TABLE tasks ADD COLUMN identity_json TEXT")
        self.db.commit()

    def recover_interrupted(self):
        """Recover the legacy per-output journal only under its coordinator lease."""
        with self.db:
            return self.db.execute("UPDATE tasks SET state='interrupted' WHERE state='running'").rowcount

    def cached(self, task_id, inputs):
        row = self.db.execute(
            "SELECT state,result,artifact,digest,inputs FROM tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        if not row or row[0] != "completed" or row[4] != inputs:
            return None
        try:
            if row[2] and file_digest(row[2]) == row[3]:
                result = json.loads(row[1])
                if artifacts_valid(result.get("artifacts", [])):
                    return result
        except (OSError, ValueError):
            pass
        return None

    def start(self, task, inputs):
        self.db.execute("""INSERT INTO tasks
            (task_id,kind,dependencies,inputs,state,attempts,updated,identity_json)
            VALUES (?,?,?,?,'running',1,?,?) ON CONFLICT(task_id) DO UPDATE SET
            inputs=excluded.inputs,state='running',result=NULL,artifact=NULL,digest=NULL,
            error=NULL,attempts=tasks.attempts+1,updated=excluded.updated,identity_json=excluded.identity_json""",
            (task.key, task.kind, json.dumps(task.dependencies), inputs, time.time(), json.dumps(task.identity)))
        self.db.commit()

    def finish(self, key, state, result):
        artifact = result.get("artifact")
        digest = file_digest(artifact) if artifact else None
        if digest:
            result["artifact_sha256"] = digest
        self.db.execute("""UPDATE tasks SET state=?,result=?,artifact=?,digest=?,error=?,updated=?
                           WHERE task_id=?""",
                        (state, json.dumps(result), artifact, digest,
                         result.get("error"), time.time(), key))
        self.db.commit()

    def close(self):
        self.db.close()
