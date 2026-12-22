"""Lot-owned checkpoint coordinator; SQLite and external-file completion receipts."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import sqlite3
import sys

from core.pipeline.checkpoint_plan import WorkKey, initialize_checkpoints, invalidate, register_plan
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.sqlite_lock import begin_immediate
from core.pipeline.task_store import artifacts_valid, run_lease

logger = logging.getLogger(__name__)

PENDING_SQL = """
    SELECT u.step,u.unit,u.input_id,u.logical_version,u.config_id,u.attempt,u.failures
    FROM checkpoint_units u INDEXED BY checkpoint_pending
    WHERE u.lot=? AND u.step=? AND u.state IN ('pending','interrupted','retry')
      AND (u.state <> 'retry' OR u.unit NOT IN (SELECT value FROM json_each(?)))
      AND NOT EXISTS (
        SELECT 1 FROM checkpoint_dependencies d
        JOIN checkpoint_units p ON p.lot=d.lot AND p.step=d.parent_step AND p.unit=d.parent_unit
        WHERE d.lot=u.lot AND d.step=u.step AND d.unit=u.unit AND p.state<>'completed'
      )
    ORDER BY u.unit LIMIT ?
"""


@dataclass(frozen=True)
class Claim:
    key: WorkKey
    input_id: str
    logical_version: str
    config_id: str
    attempt: int
    retry: bool = False


def _status(db, lot):
    revision = db.execute("SELECT revision FROM checkpoint_lots WHERE lot=?", (lot,)).fetchone()
    steps = {}
    for step, state, count in db.execute(
        "SELECT step,state,count(*) FROM checkpoint_units WHERE lot=? GROUP BY step,state", (lot,)
    ):
        steps.setdefault(step, {})[state] = count
    active = [counts for counts in steps.values() if sum(counts.values()) > counts.get("retired", 0)]
    return {"lot": lot, "revision": revision[0] if revision else None, "steps": steps,
            "complete": bool(active) and all(
                sum(counts.values()) == counts.get("completed", 0) + counts.get("retired", 0)
                for counts in active)}


def checkpoint_status(path, lot):
    """Read only ledger counts, without migrating or opening any output files."""
    path = Path(path).resolve()
    if path.is_file():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='checkpoint_units'").fetchone():
                return _status(db, lot)
    return {"lot": lot, "revision": None, "steps": {}, "complete": False}


def require_complete(db, lot):
    """Block mixed revisions in Workspace consumers; unmigrated lots are untouched."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='checkpoint_units'").fetchone():
        return
    row = db.execute("SELECT revision FROM checkpoint_lots WHERE lot=?", (lot,)).fetchone()
    if row is None:
        return
    if (not db.execute("SELECT 1 FROM checkpoint_units WHERE lot=? AND state<>'retired' LIMIT 1",
                       (lot,)).fetchone() or db.execute(
        "SELECT 1 FROM checkpoint_units WHERE lot=? AND state NOT IN ('completed','retired') LIMIT 1",
        (lot,)).fetchone()):
        raise ValueError(f"Checkpoint incompleto: {lot}; riprendere la pipeline prima della consegna")
    return row[0]


class CheckpointStore:
    """Use only inside checkpoint_coordinator; no worker owns a DB connection."""
    def __init__(self, path, lot, progress):
        self.path, self.lot, self.progress = Path(path).resolve(), lot, progress
        self.active = True
        self.claimed = 0
        self.failed_attempts = 0

    @contextmanager
    def transaction(self, db=None):
        if not self.active:
            raise RuntimeError("Checkpoint coordinator is closed")
        if db is not None:
            # S3: share the Workspace write transaction with the actual result.
            if not db.in_transaction or Path(db.execute("PRAGMA database_list").fetchone()[2]).resolve() != self.path:
                raise ValueError("An active transaction on this Workspace is required")
            yield db
            return
        with closing(sqlite3.connect(self.path, timeout=1)) as own:
            own.execute("PRAGMA foreign_keys=ON")
            with own:
                begin_immediate(own, max_wait=180, on_wait=lambda elapsed: logger.info(
                    'Checkpoint | lot=%s | waiting for SQLite writer | %.1fs', self.lot, elapsed))
                yield own

    def register_plan(self, units, *, replace_step=None):
        self.progress.set_activity("registering plan and dependency changes")
        with self.transaction() as db:
            result = register_plan(db, self.lot, units, replace_step=replace_step)
        logger.info("Checkpoint | lot=%s | plan | %s", self.lot, result)
        return result

    def invalidate(self, keys):
        self.progress.set_activity("invalidating dependency branches")
        with self.transaction() as db:
            count = invalidate(db, self.lot, keys)
        logger.info("Checkpoint | lot=%s | invalidated=%s", self.lot, count)
        return count

    def claim(self, step, limit=1, *, defer_retries=()):
        if type(limit) is not int or limit < 1:
            raise ValueError("Positive checkpoint batch size required")
        self.progress.set_activity(f"step={step} | querying pending work")
        with self.transaction() as db:
            rows = db.execute(PENDING_SQL, (self.lot, step, json.dumps(list(defer_retries)), limit)).fetchall()
            db.executemany("UPDATE checkpoint_units SET state='running',attempt=attempt+1,error=NULL "
                           "WHERE lot=? AND step=? AND unit=?",
                           ((self.lot, row[0], row[1]) for row in rows))
        self.claimed += len(rows)
        self.progress.set_activity(f"step={step} | batch claimed={len(rows)} | awaiting result")
        return [Claim(WorkKey(row[0], row[1]), *row[2:5], row[5]+1, row[6] > 0) for row in rows]

    def _checked_update(self, db, claim, sql, values):
        cursor = db.execute(
            "UPDATE checkpoint_units SET " + sql +
            " WHERE lot=? AND step=? AND unit=? AND state='running' AND attempt=?",
            (*values, self.lot, claim.key.step, claim.key.unit, claim.attempt))
        if cursor.rowcount != 1:
            raise ValueError("Stale checkpoint claim")

    def confirm(self, claim, result, *, artifacts=(), db=None):
        """Files must be atomically published first; DB results share caller commit."""
        self.progress.set_activity(f"step={claim.key.step} | verifying and recording result")
        receipts = [{"artifact": str(Path(path).resolve()), "sha256": file_digest(path)}
                    for path in artifacts]
        payload = json.dumps({"result": result, "artifacts": receipts})
        with self.transaction(db) as tx:
            self._checked_update(tx, claim, "state='completed',result=?,error=NULL", (payload,))
        # A caller-managed transaction could still roll back; never report it
        # as completed before the outer commit. The final summary rereads DB.
        if db is None:
            self.progress.advance()
        self.progress.set_activity(f"step={claim.key.step} | awaiting next result")

    def fail(self, claim, code, *, retryable=True, db=None):
        """Persist a safe error code, not exception messages or document content."""
        with self.transaction(db) as tx:
            self._checked_update(tx, claim,
                "state=CASE WHEN ? AND failures+1<max_failures THEN 'retry' ELSE 'failed' END,"
                "failures=failures+1,error=?,result=NULL", (int(retryable), code))
            retry = tx.execute("SELECT state FROM checkpoint_units WHERE lot=? AND step=? AND unit=?",
                               (self.lot, claim.key.step, claim.key.unit)).fetchone()[0] == 'retry'
        self.failed_attempts += 1
        # Aggregate repeated failures in the heartbeat/final report.
        if self.failed_attempts == 1:
            logger.warning("Checkpoint | lot=%s | step=%s | attempt failed", self.lot, claim.key.step)
        self.progress.set_activity(f"step={claim.key.step} | failed attempts={self.failed_attempts}")
        return retry

    def verify(self, step, *, validate_result=None, on_invalid=None):
        """Explicitly verify completed receipts; DB-native consumers supply validator."""
        # A long Verify must not hold SQLite's database-wide writer lock while
        # hashing files. The lot lease keeps this scope stable.
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            total = db.execute("SELECT count(*) FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
                               (self.lot, step)).fetchone()[0]
            invalid = []
            with progress_operation(f"Checkpoint Verify | {self.lot} | {step}", total=total) as progress:
                for unit, raw in db.execute("SELECT unit,result FROM checkpoint_units "
                                            "WHERE lot=? AND step=? AND state='completed'", (self.lot, step)):
                    key = WorkKey(step, unit)
                    try:
                        receipt = json.loads(raw)
                        valid = artifacts_valid(receipt["artifacts"])
                        if valid and validate_result is not None:
                            valid = validate_result(db, key, receipt["result"])
                    except (OSError, ValueError, KeyError, TypeError):
                        valid = False
                    if not valid:
                        invalid.append(key)
                        if on_invalid:
                            on_invalid(key)
                    progress.advance()
                db.rollback()
                affected = self.invalidate(invalid) if invalid else 0
                progress.finish(status="partial" if invalid else None,
                                details=f"verified={total} invalid={len(invalid)} affected={affected}")
        return {"verified": total, "invalid": len(invalid), "affected": affected}


@contextmanager
def checkpoint_coordinator(path, lot, *, interval=15.0, recover_steps=()):
    """Acquire one lot lease before recovery; different lots may share SQLite."""
    if not isinstance(lot, str) or not lot:
        raise ValueError("Stable lot identity required")
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = path.with_name(path.name + ".locks") / (fingerprint(lot) + ".lock")
    with progress_operation(f"Checkpoint | {lot} | {path}", interval=interval) as progress:
        progress.set_activity("acquiring lot lease")
        with run_lease(lock):
            store = CheckpointStore(path, lot, progress)
            try:
                progress.set_activity("initializing ledger and recovering interrupted work")
                with closing(sqlite3.connect(path, timeout=30)) as db:
                    db.execute("PRAGMA journal_mode=WAL")
                with store.transaction() as db:
                    initialize_checkpoints(db)
                    sql = "UPDATE checkpoint_units SET state='interrupted' WHERE lot=? AND state='running'"
                    if recover_steps:
                        sql += " AND step IN (" + ",".join("?" for _ in recover_steps) + ")"
                    recovered = db.execute(sql, (lot, *recover_steps)).rowcount
                logger.info("Checkpoint | lot=%s | recovered=%s", lot, recovered)
                yield store
            finally:
                store.active = False
                status = checkpoint_status(path, lot)
                counts = {}
                for step in status["steps"].values():
                    for state, count in step.items():
                        counts[state] = counts.get(state, 0) + count
                details = (f"revision={status['revision']} | claimed={store.claimed} | "
                           f"failed attempts={store.failed_attempts} | counts={counts} | db={path}")
                if sys.exc_info()[0] is not None:
                    logger.info("Checkpoint | lot=%s | aborted | %s", lot, details)
                complete = status["complete"]
                if recover_steps:
                    complete = all(state in ("completed", "retired")
                                   for step in recover_steps for state in status["steps"].get(step, {}))
                progress.finish(status="partial" if not complete else None, details=details)
