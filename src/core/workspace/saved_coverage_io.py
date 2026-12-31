"""Streaming readers for the archived inventory and canonical Effective projection."""
import csv
import hashlib
import json
import sqlite3
import zlib
from collections import defaultdict
from contextlib import closing
from functools import lru_cache
from pathlib import Path

from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation
from core.workspace.canonical_page_state import stored_page_state


def accepted_directory(runs):
    """Keep the project archive beside runs, and custom workspaces self-contained."""
    location = Path(runs).resolve()
    root = location.parent if location.name.casefold() == "runs" else location
    return root / "recovery" / "accepted"


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream, delimiter=";")


def readonly(stack, path):
    conn = stack.enter_context(closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)))
    conn.execute("PRAGMA query_only=ON")
    conn.execute("BEGIN")
    return conn


def _version(accepted):
    files = ((accepted / name).stat() for name in ("summary.json", "pages.csv"))
    return tuple((s.st_ino, s.st_size, s.st_mtime_ns) for s in files)


def closed_outcomes(accepted):
    return _closed(accepted, _version(accepted))


@lru_cache(maxsize=1)
def _closed(accepted, version):
    report = json.loads((accepted / "summary.json").read_bytes())
    closed = {}
    for row in records(accepted / "pages.csv"):
        if not row["key"] or row["key"] in closed:
            raise ValueError("invalid closed identity")
        closed[row["key"]] = row.get("reason") or "unknown"
    if not closed or len(closed) != report["pages"] or _version(accepted) != version:
        raise ValueError("incomplete closed cohort")
    return closed


def pending_scope(scope, accepted):
    """Keep archived outcomes separate from new observations, across all aliases."""
    closed = closed_outcomes(accepted)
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


def confirmed(aliases):
    return bool(aliases) and all(
        row["independent_coverage_confirmed"] is True and row["coverage_basis"] == "independent_whole_page"
        for _, row in aliases
    )


def valid_digest(value):
    return isinstance(value, str) and len(value) == 64 and not set(value) - set("0123456789abcdef")


def matching_documents(db, digests):
    # Staged parse documents are private and can coexist with the prior generation.
    return db.execute("""
        SELECT lot,id,json_extract(payload,'$.source_digest') FROM documents
        WHERE lot NOT GLOB ':parse:*'
          AND json_extract(payload,'$.source_digest') IN (SELECT value FROM json_each(?))
    """, (json.dumps(list(digests)),))


def projection(db, pages):
    """Resolve physical aliases before reading any Effective payload."""
    refs = defaultdict(list)
    if not pages:
        return refs
    requested = defaultdict(set)
    for key in pages:
        digest, _, number = key.rpartition("-")
        if (not valid_digest(digest)
                or not number.isdecimal() or int(number) < 1 or str(int(number)) != number):
            raise ValueError("invalid physical page")
        requested[digest].add(int(number))
    invalid = set()
    with progress_operation("Physical aliases for pending pages", total=None) as progress:
        for lot, doc, digest in matching_documents(db, requested):
            progress.advance()
            rows = db.execute("""
                SELECT p.ref,p.number,e.payload FROM pages p
                LEFT JOIN explorer_projection e ON e.lot=p.lot AND e.ref=p.ref AND e.stage='effective'
                WHERE p.lot=? AND p.doc=? AND p.number IN (SELECT value FROM json_each(?))
            """, (lot, doc, json.dumps(sorted(requested[digest]))))
            for ref, number, raw in rows:
                key = f"{digest}-{number}"
                row = json.loads(raw) if raw else {}
                if (row.get("source_sha256"), row.get("page"), row.get("ref")) != (digest, number, ref):
                    invalid.add(key)
                    continue
                stored_page_state(row, "effective")
                refs[key].append(((lot, ref), row))
        for key in invalid:
            refs.pop(key, None)
        progress.finish(details=f"requested={len(pages)} resolved={len(refs)} missing={len(pages)-len(refs)}")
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
