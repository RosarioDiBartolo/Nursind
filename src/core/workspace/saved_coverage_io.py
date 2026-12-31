"""Streaming readers for the archived inventory and canonical Effective projection."""
import csv
import hashlib
import json
import re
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


def native_scope(report, seed, expected, *, ocr=0):
    """Bounds are separate so a missing native page cannot be replaced by an OCR one."""
    if not seed or expected < 1 or ocr < 0:
        raise ValueError("invalid native scope")
    selected = [r for r in records(report) if r["seme"] == seed and (
        r["tipo"] == "nativo" and r["copertura_prima"] in {"undetermined", "conditional"}
        or ocr and r["tipo"] == "OCR")]
    size = expected + ocr
    if (len(selected) != size or sum(r["tipo"] == "OCR" for r in selected) != ocr
            or len({r["revisione_iniziale"] for r in selected}) != 1
            or any(len({r[k] for r in selected}) != size for k in ("id", "chiave", "rif_sha", "prova"))
            or len({r["chiave"].split("-")[0] for r in selected}) != size
            or any((r["lettura"] != "integrale" and (r["tipo"], r["lettura"]) != ("OCR", "parziale"))
                   or r["stato"] != "READY"
                   or not re.fullmatch(r"[A-Z]\d{2,5}", r["id"]) for r in selected)):
        raise ValueError("development scope, receipts or distinct documents changed")
    return selected


def _ocr_baseline(db, page, lot, ref, review):
    """Replay only the selected page's sealed earlier sources, never the reviewed delta."""
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.documentary_additions import apply_additions

    ai, documents = [], []
    for sid, kind, origin, raw in db.execute(
            "SELECT id,kind,origin,payload FROM sources WHERE lot=? AND ref=? AND active=1 ORDER BY rowid",
            (lot, ref)):
        source = json.loads(raw)
        if sid == review or fingerprint([lot, ref, kind, source]) != sid:
            raise ValueError("active review or unbound source")
        if (kind, origin) == ("ai", "ai") and [x["page_ref"] for x in source["pages"]] == [ref]:
            ai.append(source)
        elif (kind, origin) == ("history", "documentary_verified"):
            documents.append(source)
        elif (kind, origin) != ("history", "ai") or source.get("review_source_id") != review:
            raise ValueError("unsupported protected source")
    parsed = dict(page)
    for table, field in (("parsed_entities", "entities"), ("parsed_gaps", "gaps")):
        parsed[field] = [json.loads(r[0]) for r in db.execute(
            f"SELECT payload FROM {table} WHERE lot=? AND ref=? ORDER BY ordinal", (lot, ref))]
    if ai:
        from core.integration.ai_review_materialization import merge_ai_sources
        from core.pipeline.progress import compact_progress
        with compact_progress():
            merged, _ = merge_ai_sources([dict(document_id=page["page_ref"], pages=[parsed])], ai,
                                         adjacent_recovery=False)
        parsed, = merged[0]["pages"]
    prior = apply_additions(parsed, documents)
    return [e for e in prior["entities"] if e["type"] == "event" and not e.get("excluded")]


def native_case(db, item):
    """Reconstruct the signed starting inventory without using the review as input."""
    from core.integration.workspace_review_receive import checked_reading, events_signature

    source_id = item["prova"]
    (lot, ref), = db.execute("SELECT lot,ref FROM sources WHERE id=? AND kind='ai'", (source_id,))
    reading = checked_reading(db, lot, ref, source_id)
    meta = reading["metadata"]
    if (meta["pilot_id"] != item["id"] or meta["assignment"] != item["seme"] + "-" + item["id"]
            or meta["prior_revision"] < int(item["revisione_iniziale"])
            or meta["prior_revision"] + 1 != int(item["revisione_lettura"])
            or hashlib.sha256(f"{lot}|{ref}".encode()).hexdigest() != item["rif_sha"]
            or f"{reading['source_digest']}-{meta['page_no']}" != item["chiave"]):
        raise ValueError("native receipt mismatch")
    (raw,), = db.execute("SELECT payload FROM pages WHERE lot=? AND ref=?", (lot, ref))
    page = json.loads(raw)
    ctx = page["integration_context"]
    if "tipo" in item:
        from core.pipeline.fingerprints import fingerprint
        layout = ctx["spatial_context"]
        scanned = any(w.get("confidence") is not None for w in layout["words"])
        if (fingerprint(layout) != page["geometry"]["layout_revision"]
                or item["tipo"] != ("OCR" if scanned else "nativo")):
            raise ValueError("layout or extraction method changed")
    if (page["page_ref"] != ref or ctx["revision"] != reading["revision"]
            or page["page_record"]["source_digest"] != reading["source_digest"]
            or ctx["page"].get("source_mismatch") or ctx["page"]["source_digest"] != reading["source_digest"]
            or str(ctx["page"]["page_no"]) != str(meta["page_no"])
            or str(ctx["spatial_context"]["page_no"]) != str(meta["page_no"])):
        raise ValueError("native layout identity changed")
    if item.get("tipo") == "OCR":
        events = _ocr_baseline(db, page, lot, ref, source_id)
    else:
        events = [json.loads(row[0]) for row in db.execute(
            "SELECT payload FROM parsed_entities WHERE lot=? AND ref=? AND kind='event'", (lot, ref))]
        if any(e["provenance"]["origin"] != "parser" for e in events):
            raise ValueError("native inventory has protected sources")
    if (any(e.get("excluded") or e["page_ref"] != ref for e in events)
            or len({e["id"] for e in events}) != len(events)
            or len(events) != int(item["eventi_prima"])
            or events_signature(e["value"] for e in events) != item["firma_prima"]
            or item["firma_prima"] != meta["before_events_sha256"]):
        raise ValueError("signed baseline unavailable")
    return page, events, reading["observations"]
