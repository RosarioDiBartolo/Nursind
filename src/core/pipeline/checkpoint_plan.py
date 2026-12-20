"""Stable checkpoint identities and dependency invalidation (caller transaction)."""
from dataclasses import dataclass
from pathlib import Path

from core.pipeline.fingerprints import fingerprint


@dataclass(frozen=True)
class WorkKey:
    step: str
    unit: str


@dataclass(frozen=True)
class WorkUnit:
    key: WorkKey
    input_id: str
    logical_version: str
    config_id: str
    dependencies: tuple[WorkKey, ...] = ()
    max_failures: int = 3


def configuration_id(settings, *, relevant):
    """Only explicitly selected semantic settings participate in identity."""
    return fingerprint({key: settings.get(key) for key in relevant})


def initialize_checkpoints(db):
    # Do not use executescript: it implicitly commits a caller transaction.
    for statement in Path(__file__).with_name("checkpoint_schema.sql").read_text(
            encoding="utf-8").split(";"):
        if statement.strip():
            db.execute(statement)


def invalidate(db, lot, keys):
    """Reset the given units and all transitive dependents within this lot."""
    db.execute("CREATE TEMP TABLE IF NOT EXISTS checkpoint_roots(step,unit,PRIMARY KEY(step,unit))")
    db.execute("DELETE FROM checkpoint_roots")
    db.executemany("INSERT OR IGNORE INTO checkpoint_roots VALUES (?,?)",
                   ((key.step, key.unit) for key in keys))
    db.execute("""
        WITH RECURSIVE affected(step,unit) AS (
            SELECT step,unit FROM checkpoint_roots
            UNION
            SELECT d.step,d.unit FROM checkpoint_dependencies d JOIN affected a
              ON d.parent_step=a.step AND d.parent_unit=a.unit WHERE d.lot=?
        )
        UPDATE checkpoint_units SET state='pending',failures=0,result=NULL,error=NULL
        WHERE lot=? AND state<>'retired' AND (step,unit) IN (SELECT step,unit FROM affected)
    """, (lot, lot))
    count = db.execute("SELECT changes()").fetchone()[0]
    if count:
        db.execute("UPDATE checkpoint_lots SET revision=revision+1 WHERE lot=?", (lot,))
    return count


def register_plan(db, lot, units, *, replace_step=None):
    """Register changed/new work; a full replacement also retires absent units."""
    units = list(units)
    keys = {u.key for u in units}
    if len(keys) != len(units) or any(
        not all((u.key.step, u.key.unit, u.input_id, u.logical_version, u.config_id))
        or u.max_failures < 1 or (replace_step is not None and u.key.step != replace_step)
        for u in units
    ):
        raise ValueError("Invalid checkpoint plan")
    db.execute("INSERT OR IGNORE INTO checkpoint_lots(lot) VALUES (?)", (lot,))
    changed = []
    for u in units:
        key = (lot, u.key.step, u.key.unit)
        row = db.execute(
            "SELECT input_id,logical_version,config_id,state,max_failures FROM checkpoint_units "
            "WHERE lot=? AND step=? AND unit=?", key).fetchone()
        identity = (u.input_id, u.logical_version, u.config_id)
        old_deps = {tuple(r) for r in db.execute(
            "SELECT parent_step,parent_unit FROM checkpoint_dependencies WHERE lot=? AND step=? AND unit=?", key)}
        deps = {(d.step, d.unit) for d in u.dependencies}
        if row is None:
            db.execute("INSERT INTO checkpoint_units(lot,step,unit,input_id,logical_version,config_id,state,max_failures)"
                       " VALUES (?,?,?,?,?,?,'pending',?)", (*key, *identity, u.max_failures))
            changed.append(u.key)
        elif tuple(row[:3]) != identity or row[3] == 'retired' or old_deps != deps:
            db.execute("UPDATE checkpoint_units SET input_id=?,logical_version=?,config_id=?,state='pending',"
                       "max_failures=? WHERE lot=? AND step=? AND unit=?", (*identity, u.max_failures, *key))
            changed.append(u.key)
        elif row[4] != u.max_failures:
            db.execute("UPDATE checkpoint_units SET max_failures=?,"
                       "state=CASE WHEN state='retry' AND failures>=? THEN 'failed' ELSE state END "
                       "WHERE lot=? AND step=? AND unit=?",
                       (u.max_failures, u.max_failures, *key))
    # All endpoints now exist, including forward references.
    changed_keys = set(changed)
    for u in units:
        if u.key not in changed_keys:
            continue
        key = (lot, u.key.step, u.key.unit)
        db.execute("DELETE FROM checkpoint_dependencies WHERE lot=? AND step=? AND unit=?", key)
        db.executemany("INSERT INTO checkpoint_dependencies VALUES (?,?,?,?,?)",
                       ((*key, d.step, d.unit) for d in set(u.dependencies)))
    # Check only changed edges for a cycle; do not walk the completed graph on Resume.
    for key in changed:
        if db.execute("""
            WITH RECURSIVE parents(step,unit) AS (
                SELECT parent_step,parent_unit FROM checkpoint_dependencies WHERE lot=? AND step=? AND unit=?
                UNION SELECT d.parent_step,d.parent_unit FROM checkpoint_dependencies d
                JOIN parents p ON d.step=p.step AND d.unit=p.unit WHERE d.lot=?
            ) SELECT 1 FROM parents WHERE step=? AND unit=?
        """, (lot, key.step, key.unit, lot, key.step, key.unit)).fetchone():
            raise ValueError("Cyclic checkpoint dependency")
    retired = []
    if replace_step is not None:
        retired = [WorkKey(replace_step, row[0]) for row in db.execute(
            "SELECT unit FROM checkpoint_units WHERE lot=? AND step=? AND state<>'retired'", (lot, replace_step))
            if WorkKey(replace_step, row[0]) not in keys]
    affected = invalidate(db, lot, changed + retired) if changed or retired else 0
    db.executemany("UPDATE checkpoint_units SET state='retired' WHERE lot=? AND step=? AND unit=?",
                   ((lot, key.step, key.unit) for key in retired))
    return {"changed": len(changed), "retired": len(retired), "invalidated": affected}
