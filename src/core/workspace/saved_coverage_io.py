"""Streaming readers for the archived inventory and canonical Effective projection."""
import csv
import hashlib
import json
import sqlite3
import zlib
from collections import defaultdict
from contextlib import closing

from core.pipeline.completion import track_progress
from core.workspace.canonical_page_state import stored_page_state


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream, delimiter=";")


def readonly(stack, path):
    conn = stack.enter_context(closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)))
    conn.execute("PRAGMA query_only=ON")
    conn.execute("BEGIN")
    return conn


def pending_scope(scope, accepted):
    """Keep archived outcomes separate from new observations, across all aliases."""
    closed = {row["key"] for row in records(accepted / "pages.csv")}
    if not closed:
        raise ValueError("empty closed cohort")
    pages = {}
    reused = set()
    for row in records(scope):
        if row["key"] in closed:
            reused.add(row["key"])
            continue
        if row["key"] in pages:
            raise ValueError("duplicate physical page")
        pages[row["key"]] = row
    return pages, reused


def inventories(pages, archive):
    exports = {}
    for name, seal in track_progress([
        ("ref3759.csv", "impronte3759.json"),
        ("esteso-ref3759.csv", "esteso-sha3759.json"),
        ("raccordo3772.csv", "impronte3772.json"),
    ], total=3, stage="Validate archived evidence"):
        checks = json.loads((archive / seal).read_bytes())
        path = archive / name
        if hashlib.sha256(path.read_bytes()).hexdigest() != checks.get("output", checks)[name]:
            raise ValueError("inventory digest mismatch")
        exports[name] = {(x["lot"], x["ref"]): x for x in records(path) if x["key"] in pages}
    return pages, list(exports.values())


def projection(db, pages):
    refs = defaultdict(list)
    count = db.execute("SELECT COUNT(*) FROM explorer_projection WHERE stage='effective'").fetchone()[0]
    query = "SELECT lot,ref,payload FROM explorer_projection WHERE stage='effective'"
    for lot, ref, raw in track_progress(db.execute(query), total=count, stage="Canonical Effective"):
        row = json.loads(raw)
        key = f"{row['source_sha256']}-{row['page']}"
        if key in pages:
            stored_page_state(row, "effective")
            refs[key].append(((lot, ref), row))
    return refs


def detail(db, ref):
    raw = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", ref).fetchone()
    if not raw:
        return None, None
    return hashlib.sha256(raw[0]).hexdigest(), raw[0]


def events(db, ref):
    sql = """SELECT entity_id, json_extract(payload,'$.event_ts'),
             json_extract(payload,'$.event_kind') FROM ready_projection WHERE lot=? AND ref=?"""
    return {i: (ts, direction) for i, ts, direction in db.execute(sql, ref)}


def checkpoint(db, key):
    row = db.execute("SELECT source,policy,status,digest,payload FROM pages WHERE k=?", (key,)).fetchone()
    if row:
        return (*row[:4], json.loads(zlib.decompress(row[4])))


def searches(db, ref):
    sql = """SELECT payload_json FROM evidence
        WHERE job_id=(SELECT job_id FROM jobs LIMIT 1) AND lot=? AND ref=? AND kind='searches'
        ORDER BY iteration DESC LIMIT 1"""
    hit = db.execute(sql, ref).fetchone()
    return json.loads(zlib.decompress(hit[0])) if hit else []
