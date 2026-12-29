"""Single SQLite backup and independent resumable E2 receipts."""

from contextlib import closing
import json
import logging
import shutil
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.workspace import global_parser_replay as replay
from core.workspace.e2.identity import REVISION

LOG = logging.getLogger(__name__)


def publish(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, indent=2), encoding="utf8")
    tmp.replace(path)


def freeze(source, out, op):
    target = out / f"workspace-{REVISION}.sqlite"
    receipt = out / "snapshot.json"
    if target.exists():
        seal = json.loads(receipt.read_bytes())
        replay.need(seal == stamp(target), "snapshot_changed")
        with closing(replay.ro(target)) as db:
            replay.need(replay.revision(db) == REVISION, "snapshot_revision")
        LOG.info("E2 snapshot reused | %s", target)
        return target
    tmp = target.with_suffix(".partial")
    replay.need(not tmp.exists(), "unfinished_backup")
    with closing(replay.ro(source)) as db:
        replay.need(replay.revision(db) == REVISION, "wrong_source_revision")
        count = db.execute("pragma page_count").fetchone()[0]
        size = count * db.execute("pragma page_size").fetchone()[0]
        replay.need(shutil.disk_usage(out).free > size + 2**30, "no_space")
        op.phase("E2 SQLite backup 3563", total=count)

        def progress(status, remaining, total):
            replay.need(total == count and total - remaining >= op.done, "backup_restarted")
            op.advance(total - remaining - op.done)

        with closing(sqlite3.connect(tmp)) as copy:
            db.backup(copy, pages=2048, progress=progress)
            replay.need(
                replay.revision(copy) == REVISION and replay.revision(db) == REVISION,
                "backup_revision",
            )
            replay.need(
                copy.execute("pragma journal_mode=delete").fetchone()[0] == "delete",
                "snapshot_journal",
            )
    tmp.rename(target)
    publish(receipt, stamp(target))
    LOG.info("E2 frozen | %s | bytes=%d", target, size)
    return target


def stamp(path):
    stat = path.stat()
    return dict(revision=REVISION, size=stat.st_size, modified_ns=stat.st_mtime_ns)


def init(cache):
    cache.execute("create table if not exists profile(key text primary key,dep text,seconds text)")
    cache.execute(
        "create table if not exists results(key text primary key,dep text,summary text,payload blob,seal text)"
    )


def save(cache, record):
    with cache:
        cache.execute(
            "insert or replace into results values(?,?,?,?,?)",
            (
                record["key"],
                record["dep"],
                json.dumps(record["summary"]),
                replay.packed(record),
                fingerprint(record),
            ),
        )


def read(cache, key, dep=None):
    row = cache.execute("select dep,payload,seal from results where key=?", (key,)).fetchone()
    if not row or not row[0] or (dep is not None and row[0] != dep):
        return None
    record = replay.unpack(row[1])
    replay.need(
        fingerprint(record) == row[2]
        and record["dep"] == row[0]
        and record["key"] == key
        and record["status"] == "HOLD",
        "checkpoint_corrupt",
    )
    return record
