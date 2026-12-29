"""E2 diagnostic identities. A matching receipt can never authorize a write."""

import hashlib
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import document_pass as work, global_parser_replay as replay

REVISION = 3563
LEGACY = "b0fd22137727944241a6ffbe3d120d7c65e4e44bfbfa9bda4412cfe8ffd94348"
OLD_WORK = "916e4e0c12271652a340ef90e3ff5b91a2c487b17ef3742f4b02b31aa918246b"
TIMED_WORK = "9cb9f43a0de481541ee8abac5ea53fdb48c052489d3b20340fdfdd5fc7f6e025"


def rules():
    module = Path(work.__file__)
    scripts = module.parents[2] / "scripts"
    files = [
        scripts / "document_pass.py",
        scripts / "preflight_targeted_ocr.py",
        *sorted(module.parent.glob("*.py")),
    ]
    parser = replay.current_parser()
    hashes = [file_digest(p) for p in files]
    old = list(hashes)
    if old[files.index(module)] == TIMED_WORK:
        old[files.index(module)] = OLD_WORK
    compatible = fingerprint([parser, *old]) == LEGACY
    return fingerprint(
        [
            parser,
            hashes,
            file_digest(scripts / "document_snapshot.py"),
            *[file_digest(p) for p in sorted(Path(__file__).parent.glob("*.py"))],
        ]
    ), compatible


def dependencies(db, members, manifests=None):
    """Include all sibling pages (period and overnight context), inactive sources and reviews."""
    result = {}
    for lot, doc in sorted(members):
        manifest = (
            manifests[lot]
            if manifests is not None
            else json.loads(
                db.execute("select manifest from lots where id=?", (lot,)).fetchone()[0]
            )
        )
        parts = [manifest["document_hashes"][doc], manifest.get("parser_revision")]
        for table, order in (
            ("pages", "number"),
            ("parsed_entities", "ordinal"),
            ("parsed_gaps", "ordinal"),
            ("detail_projection", "ref"),
            ("canonical_review_history", "ref"),
            ("sources", "id"),
            ("explorer_projection", "stage"),
            ("ready_projection", "entity_id"),
        ):
            sql = (
                "select t.* from pages t where t.lot=? and t.doc=?"
                if table == "pages"
                else f"select t.* from pages p cross join {table} t "
                "on p.lot=t.lot and p.ref=t.ref where p.lot=? and p.doc=?"
            )
            digest = hashlib.sha256()
            for row in db.execute(sql + f" order by t.ref,t.{order}", (lot, doc)):
                digest.update(
                    bytes.fromhex(
                        fingerprint(
                            [
                                hashlib.sha256(v).hexdigest() if isinstance(v, bytes) else v
                                for v in row
                            ]
                        )
                    )
                )
            parts.append(digest.hexdigest())
        parts.append(
            db.execute("select payload from documents where lot=? and id=?", (lot, doc)).fetchone()[
                0
            ]
        )
        detached = db.execute(
            "select id,generation,reason,payload from detached_sources where lot=? "
            "and json_extract(payload,'$.ref') in (select ref from pages where lot=? and doc=?) "
            "order by id,generation",
            (lot, lot, doc),
        )
        parts.append([tuple(row) for row in detached])
        if len(members) > 1:
            parts.append(file_digest(doc))
        result[fingerprint([lot, doc])] = fingerprint(parts)
    return result


def inputs(rows, archive, history, truth, simulate, manifest, ledger, producer):
    first = rows[0]
    sha, lot, doc = first["sha"], first["lot"], first["doc"]
    paths = [
        Path(doc),
        *[
            archive[0] / "pages" / sha / f"{r['page']:05d}.json.gz"
            for r in rows
            if r["medium_present"]
        ],
    ]
    files = [file_digest(p) if p.is_file() else None for p in paths]
    receipts = [[h["receipt_sha256"] for h in history.get((sha, r["page"]), [])] for r in rows]
    common = [
        simulate,
        [truth.get((lot, r["ref"])) for r in rows],
        rows,
        manifest["document_hashes"][doc],
        files,
        receipts,
    ]
    scoped = [
        [
            archive[1].get((sha, r["page"])),
            archive[2].get("decisions", {}).get(f"{sha}-{r['page']}"),
        ]
        for r in rows
    ]
    return fingerprint([producer, scoped, *common]), fingerprint(
        [REVISION, LEGACY, ledger, *common]
    )


def migrate(old, key, legacy_dep, compatible, db, rows):
    if not compatible or old is None:
        return None
    hit = old.execute(
        "select payload from results where key=? and dep=?", (key, legacy_dep)
    ).fetchone()
    if not hit:
        return None
    record = replay.unpack(hit[0])
    replay.need(
        [record[k] for k in ("key", "dep", "revision", "rules", "status")]
        == [key, legacy_dep, REVISION, LEGACY, "HOLD"],
        "legacy_identity",
    )
    pages = record["pages"]
    replay.need(
        len(rows) == len(pages) and work.summarize(pages) == record["summary"], "legacy_summary"
    )
    for r, p in zip(rows, pages):
        raw = db.execute(
            "select payload from detail_projection where lot=? and ref=?", (r["lot"], r["ref"])
        ).fetchone()[0]
        current = replay.unpack(raw)["page"]
        replay.need(
            p["page"] == r["page"]
            and p["preimage"] == fingerprint(current)
            and p["traces"]["published"]["frame"] == current["geometry"]["layout_revision"],
            "legacy_preimage",
        )
    return pages


def check_current(db, sha, expected, revision):
    """Caller owns the read transaction. Ordinary prepare/check_current/approval remain mandatory."""
    replay.need(db.in_transaction and replay.revision(db) == revision, "stale_revision")
    members = set(
        map(
            tuple,
            db.execute(
                "select lot,id from documents where json_extract(payload,'$.source_digest')=?",
                (sha,),
            ),
        )
    )
    replay.need(
        bool(members)
        and {fingerprint(list(pair)) for pair in members} == set(expected)
        and dependencies(db, members) == expected,
        "group_changed",
    )
