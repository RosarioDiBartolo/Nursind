"""Validate a bounded history reconciliation without restoring old reviews."""
import json

from core.pipeline.fingerprints import fingerprint

ACTION = "scope_detached_history"
ROLLBACK = "rollback_detached_history"


class HistoryRecords(dict):
    """Lot-wide holds remain visible to callers without a physical target."""

    def __init__(self):
        super().__init__()
        self.bound = {}


def detached_snapshot(db, lot):
    cursor = db.execute("SELECT * FROM detached_sources WHERE lot=? ORDER BY id", (lot,))
    columns = [field[0] for field in cursor.description]
    return sorted((dict(zip(columns, row)) for row in cursor),
                  key=lambda r: (r["id"], r.get("generation", "")))


def _bound_targets(db, lot, rows):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='changes'").fetchone():
        return {}
    result = db.execute("SELECT revision,action,detail FROM changes WHERE lot=? "
                        "AND action IN (?,?) ORDER BY revision DESC LIMIT 1",
                        (lot, ACTION, ROLLBACK)).fetchone()
    if not result or result[1] != ACTION:
        return {}
    data = json.loads(result[2])
    if (data.pop("digest") != fingerprint(data) or data["lot"] != lot
            or data["revision"] != result[0] or data["inventory"] != fingerprint(rows)
            or len(data["proofs"]) != len(rows)):
        return {}
    protected = set()
    for row, proof in zip(rows, data["proofs"]):
        source = json.loads(row["payload"])
        if (proof["row_digest"] != fingerprint(row) or proof["source_id"] != row["id"]
                or proof["generation"] != row["generation"]
                or source["payload"]["evidence"] != proof["evidence"]):
            return {}
        protected.add((proof["sha"], proof["page"]))
    targets = {}
    for ref, sha, number in data["targets"]:
        if (sha, number) in protected or ref in targets:
            return {}
        targets[ref] = (sha, number)
    return targets


def bound_targets(db, lot, rows):
    try:
        return _bound_targets(db, lot, rows)
    except (ValueError, KeyError, TypeError, AttributeError):
        return {}
