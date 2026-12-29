"""Per-document diagnostic checkpoint, including exact 3563 imports."""

from collections import Counter
import json
from time import perf_counter

from core.pipeline.fingerprints import fingerprint
from core.workspace import document_pass as work, global_parser_replay as replay
from core.workspace.e2 import identity, storage, sample


def context(db, rows, aliases, manifests, archive, history, truth, simulate, ledger, producer):
    first = rows[0]
    lot = first["lot"]
    members = {(a["lot"], a["doc"]) for r in rows for a in aliases[r["sha"], r["page"]]}
    for name, _ in members:
        if name not in manifests:
            manifests[name] = json.loads(
                db.execute("select manifest from lots where id=?", (name,)).fetchone()[0]
            )
    state = identity.dependencies(db, members, manifests)
    source, legacy = identity.inputs(
        rows, archive, history, truth, simulate, manifests[lot], ledger, producer
    )
    return state, source, legacy


def process(
    cache,
    old,
    db,
    rows,
    aliases,
    manifests,
    archive,
    history,
    truth,
    simulate,
    ledger,
    producer,
    compatible,
    run,
    guard,
):
    start = perf_counter()
    timing = Counter(load=0, parse=0, expectations=0, simulations=0, write=0)
    key = sample.key(rows)
    state, source, legacy = context(
        db, rows, aliases, manifests, archive, history, truth, simulate, ledger, producer
    )
    dep = fingerprint([state, source])
    hit = storage.read(cache, key, dep)
    if hit:
        return hit, "reused", None
    first = rows[0]
    pages = identity.migrate(old, key, legacy, compatible, db, rows)
    kind = "migrated" if pages is not None else "computed"
    if pages is None:
        pages = work.document(
            db,
            rows,
            archive,
            history,
            run,
            guard,
            manifests[first["lot"]],
            truth,
            simulate,
            profile=timing,
        )
        final, _ = identity.inputs(
            rows, archive, history, truth, simulate, manifests[first["lot"]], ledger, producer
        )
        replay.need(source == final, "source_changed_during_parse")
    summary = work.summarize(pages)
    record = dict(
        key=key,
        dep=dep,
        state=state,
        source=source,
        producer=producer,
        revision=identity.REVISION,
        legacy=legacy if kind == "migrated" else None,
        rows=rows,
        simulate=simulate,
        status="HOLD",
        pages=pages,
        summary=summary,
    )
    timing["load"] = perf_counter() - start - sum(timing.values())
    before = perf_counter()
    storage.save(cache, record)
    timing["write"] = perf_counter() - before
    timing["total"] = perf_counter() - start
    return record, kind, timing


def error(cache, rows, exc):
    unbound = getattr(exc, "unbound", [])
    reason = "frozen_layout_unbound" if unbound else type(exc).__name__
    record = dict(
        key=sample.key(rows),
        dep=None,
        status="ERROR",
        reason=reason,
        summary=dict(refs=len(rows), errors=len(rows), unbound=len(unbound)),
        pages=[
            dict(page=r["page"], status="HOLD_FRAME" if r["page"] in unbound else "HOLD_DOCUMENT")
            for r in rows
        ],
    )
    storage.save(cache, record)
    return record


def recheck(db, record, revision, archive, history, truth, producer):
    """Use freshly verified external indices and a current read transaction. No authorization."""
    rows = record["rows"]
    first = rows[0]
    identity.check_current(db, first["sha"], record["state"], revision)
    manifest = json.loads(
        db.execute("select manifest from lots where id=?", (first["lot"],)).fetchone()[0]
    )
    source, _ = identity.inputs(
        rows, archive, history, truth, record["simulate"], manifest, None, producer
    )
    replay.need(
        record["status"] == "HOLD"
        and source == record["source"]
        and record["dep"] == fingerprint([record["state"], source]),
        "source_changed",
    )
