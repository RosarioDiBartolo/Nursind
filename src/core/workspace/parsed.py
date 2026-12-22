"""Private document deltas. Only promotion changes the visible Workspace lot."""

import json
from pathlib import Path

from core.drive.scan.inventory import location
from core.pipeline.fingerprints import fingerprint
from core.pipeline.completion import track_progress
from core.semantic.models import validate_document
from core.workspace.store import Workspace, dump

STEP = "parse_documents"


def staging(lot):
    return ":parse:" + fingerprint(lot)


def active(db, lot):
    row = db.execute("SELECT manifest FROM lots WHERE id=?", (lot,)).fetchone()
    return json.loads(row[0]) if row else dict(document_hashes={}, generation=None)


def inventory_token(db, lot):
    row = db.execute(
        """SELECT input_id,result FROM checkpoint_units WHERE lot=? AND step='extract_documents'
           AND unit='@inventory' AND state='completed'""",
        (lot,),
    ).fetchone()
    if not row:
        raise ValueError("Missing Extract inventory receipt")
    return fingerprint(tuple(row))


def checked_manifest(root, db, lot, info):
    from core.semantic.source import pending_path
    from core.pipeline.checkpoint_store import require_complete

    if pending_path(root).exists():
        raise ValueError("Parsed publication pending")
    require_complete(db, lot)
    stored = active(db, lot)
    if stored.get("storage") != "sqlite" or info["generation"] != stored["generation"]:
        raise ValueError("Stale Parsed revision")
    if stored["extract_inventory"] != inventory_token(db, lot):
        raise ValueError("Extract inventory changed; resume Parse")
    from core.events.extraction.ocr_recovery_overlay import load_approved
    recovery = load_approved(root, lot)
    if stored["parser"].get("ocr_recovery_revision") != (fingerprint(recovery) if recovery else None):
        raise ValueError("Approved OCR recovery changed; resume Parse")
    if any(stored["document_hashes"].get(k) != v for k, v in info["document_hashes"].items()):
        raise ValueError("Invalid Parsed document identity")
    return stored


def read_sqlite(root, info):
    path, lot = location(root)
    ws = Workspace(path)
    with ws.transaction() as db:
        stored = checked_manifest(root, db, lot, info)
        for key, digest in sorted(info["document_hashes"].items()):
            (doc,) = ws._baseline(db, lot, key, parsed=stored)[0]
            if fingerprint(validate_document(doc)) != digest:
                raise ValueError("Corrupt Parsed document")
            yield doc


def stage(ws, cp, claim, doc, result):
    lot = staging(cp.lot)
    with ws.transaction(write=True) as db:
        db.execute("INSERT OR IGNORE INTO lots VALUES(?, '{}', '', 'pending')", (lot,))
        key = doc["document_id"]
        for table in ("parsed_entities", "parsed_gaps"):
            db.execute(
                f"DELETE FROM {table} WHERE lot=? AND ref IN "
                "(SELECT ref FROM pages WHERE lot=? AND doc=?)",
                (lot, lot, key),
            )
        db.execute("DELETE FROM pages WHERE lot=? AND doc=?", (lot, key))
        db.execute("DELETE FROM documents WHERE lot=? AND id=?", (lot, key))
        ws._insert_baseline(db, lot, [doc])
        cp.confirm(claim, result, db=db)


def receipt_document(ws, db, lot, result):
    key, digest = result["key"], result["digest"]
    tmp = staging(lot)
    if db.execute("SELECT 1 FROM documents WHERE lot=? AND id=?", (tmp, key)).fetchone():
        lot = tmp
    (doc,) = ws._baseline(db, lot, key, parsed={"document_hashes": {key: digest}})[0]
    if fingerprint(validate_document(doc)) != digest:
        raise ValueError("Invalid Parsed checkpoint")
    return doc


def promote(ws, lot, root, inputs, run):
    tmp = staging(lot)
    with ws.transaction(write=True) as db:
        old = active(db, lot)
        results = {
            unit: json.loads(raw)["result"]
            for unit, raw in db.execute(
                "SELECT unit,result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
                (lot, STEP),
            )
        }
        if results.keys() != inputs.keys():
            raise ValueError("Parse incomplete, check failed checkpoints")
        ordered = [results[key] for key in inputs]
        hashes = {r["key"]: r["digest"] for r in ordered}
        if len(hashes) != len(inputs):
            raise ValueError("Duplicate document identity")
        revision = fingerprint([r["input"] for r in ordered])
        inventory = inventory_token(db, lot)
        generation = fingerprint([STEP, inventory, revision, hashes, run["parser_fingerprint"]])
        if (
            old["generation"] == generation
            and not db.execute("SELECT 1 FROM lots WHERE id=?", (tmp,)).fetchone()
        ):
            return old
        info = dict(
            storage="sqlite",
            extract_inventory=inventory,
            schema_version=1,
            stage="parsed",
            generation=generation,
            parser_revision=revision,
            document_hashes=hashes,
            parser=dict(
                run,
                document_fingerprints={r["key"]: r["input"] for r in ordered},
                input_fingerprint=revision,
            ),
        )
        if not old["generation"]:
            db.execute(
                "INSERT INTO lots VALUES(?,?,?,'pending')",
                (lot, dump(old), str(Path(root).resolve())),
            )
        changed = [
            r
            for r in ordered
            if old["document_hashes"].get(r["key"]) != r["digest"]
            or db.execute(
                "SELECT 1 FROM documents WHERE lot=? AND id=?", (tmp, r["key"])
            ).fetchone()
        ]
        docs = [receipt_document(ws, db, lot, r) for r in track_progress(
            changed, total=len(changed), stage=f"Workspace | {lot} | verifica ricevute Parsed"
        )]
        # Verify can repair a damaged row even when the expected digest is unchanged.
        for r in changed:
            old["document_hashes"][r["key"]] = None
        ws._replace_parsed(db, lot, old, info, docs)
        for table in ("parsed_entities", "parsed_gaps", "pages", "documents"):
            db.execute(f"DELETE FROM {table} WHERE lot=?", (tmp,))
        db.execute("DELETE FROM lots WHERE id=?", (tmp,))
        return info
