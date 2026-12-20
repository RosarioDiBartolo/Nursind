"""Resume Parse from S2 receipts; keep incomplete revisions private."""

import json
from pathlib import Path

from core.documents.checkpoint_runtime import resolve_document, STEP as EXTRACT
from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.events.extraction.page_checkpoint import _version
from core.events.extraction.source_context import normalize_source_doc_json
from core.events.extraction.versioning import new_run, parser_config
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.direct_parse import parse_one, PreviousDocument, complete
from core.semantic.input_coverage import verify_inputs
from core.semantic.source import parser_lock, pending_path, parser_manifest
from core.workspace.parsed import STEP, active, inventory_token, promote, receipt_document, stage
from core.workspace.store import Workspace


def ordered_inputs(db, lot, rows):
    # Keep existing ordinals when an earlier document disappears. Reassign
    # only if the CSV order changes or the free interval has been exhausted.
    previous = dict(
        db.execute(
            """SELECT unit,json_extract(result,'$.result.ordinal') FROM checkpoint_units
           WHERE lot=? AND step=? AND state='completed'""",
            (lot, STEP),
        )
    )
    inputs = {}
    last = -1
    for row in rows:
        key = row["file_id"]
        ordinal = previous.get(key)
        if ordinal is None or ordinal <= last:
            ordinal = last + (1 if previous else 1024)
        inputs[key] = (ordinal, row)
        last = ordinal
    return inputs


def plan(db, lot, inputs, run):
    receipts = dict(
        db.execute(
            "SELECT unit,result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
            (lot, EXTRACT),
        )
    )
    units = []
    for key, (index, row) in inputs.items():
        if key not in receipts:
            raise ValueError("Extract receipt missing; run Extract Documents")
        receipt = json.loads(receipts[key])
        if receipt["result"]["file_id"] != key:
            raise ValueError("Extract assignment mismatch")
        if Path(receipt["result"]["doc_json"]) != Path(row["doc_json"]):
            raise ValueError("Extract receipt differs from inventory")
        units.append(
            WorkUnit(
                WorkKey(STEP, key),
                fingerprint([index, row, receipt]),
                run["parser_fingerprint"],
                fingerprint(run["config"]),
                (WorkKey(EXTRACT, key),),
            )
        )
    return units


def previous_document(ws, lot, old, prior, root, row):
    key = normalize_source_doc_json(doc_json=row["doc_json"], input_dir=str(root / "documents"))
    digest = prior.get("document_fingerprints", {}).get(key)
    if not digest or key not in old["document_hashes"]:
        return None
    with ws.transaction() as db:
        (doc,) = ws._baseline(db, lot, key, parsed=old)[0]
        if fingerprint(doc) != old["document_hashes"][key]:
            raise ValueError("Invalid selective baseline")
        return PreviousDocument(doc, digest)


def run_parse(config, *, mode=ExecutionMode.RESUME):
    root = config.paths.pipeline_root
    settings = config.step("extract_events")
    selective = settings.get("only_incomplete_pages")
    path, lot = location(root)
    ws = Workspace(path)
    pointer = root / "parsed/run_manifest.json"
    pending = pending_path(root)
    with progress_operation(f"Parse Documents | {lot}") as progress:
        progress.phase("Verifica baseline e inventario")
        ws.initialize()
        if pointer.exists() and not pending.exists() and not ws.has_lot(lot):
            ws.import_lot(lot, root)
        with ws.checkpoints(lot) as cp, run_lease(parser_lock(root)):
            interrupted = pending.exists()
            if interrupted:
                attempt = load_json(str(pending))
                if attempt["phase"] != "sqlite":
                    raise ValueError("Recover previous parser publication before SQLite migration")
                selective = attempt["selective"]
            rows = verify_inputs(root)
            if rows is None:
                raise ValueError("Missing S2 inventory")
            _version.cache_clear()
            run = new_run(parser_config(settings.get("max_unmatched_examples_per_file", 5)))
            run["status"] = "complete"
            with ws.transaction() as db:
                old = active(db, lot)
                if (
                    not interrupted
                    and not selective
                    and mode == ExecutionMode.RESUME
                    and old.get("storage") == "sqlite"
                    and old["parser"]["parser_fingerprint"] == run["parser_fingerprint"]
                    and old["extract_inventory"] == inventory_token(db, lot)
                    and old["parser"].get("rows_digest") == fingerprint(rows)
                    and pointer.exists()
                    and load_json(str(pointer)) == old
                    and not db.execute(
                        "SELECT 1 FROM checkpoint_units WHERE lot=? AND step=? AND state NOT IN ('completed','retired') LIMIT 1",
                        (lot, STEP),
                    ).fetchone()
                ):
                    progress.finish(
                        details=f"documenti={len(rows)} riusati={len(rows)} output={path}"
                    )
                    return old
                run["rows_digest"] = fingerprint(rows)
                inputs = ordered_inputs(db, lot, rows)
                units = plan(db, lot, inputs, run)
            prior = parser_manifest(root, old) if selective and old["generation"] else {}
            write_json(str(pending), {"phase": "sqlite", "selective": bool(selective)})
            cp.register_plan(units, replace_step=STEP)
            if selective and not (interrupted and attempt.get("planned")):
                with ws.transaction() as db:
                    retry = [
                        WorkKey(STEP, row[0])
                        for row in db.execute(
                            """SELECT unit FROM checkpoint_units WHERE lot=? AND step=?
                           AND state='completed' AND json_extract(result,'$.result.incomplete')=1""",
                            (lot, STEP),
                        )
                    ]
                if retry:
                    cp.invalidate(retry)
            write_json(
                str(pending), {"phase": "sqlite", "selective": bool(selective), "planned": True}
            )
            if mode == ExecutionMode.VERIFY:

                def validate(db, key, result):
                    resolve_document(root, key.unit)
                    with ws.transaction() as tx:
                        return bool(receipt_document(ws, tx, lot, result))

                cp.verify(STEP, validate_result=validate)
            counts = ws.checkpoint_status(lot)["steps"].get(STEP, {})
            if counts.get("failed"):
                raise ValueError(
                    "Parse retry limit reached; repair inputs and invalidate failed checkpoints"
                )
            reused = counts.get("completed", 0)
            total = len(inputs) - reused
            with progress_operation(
                f"Parse Documents | {lot} | riusati={reused}", total=total
            ) as work:
                while claims := cp.claim(STEP):
                    (claim,) = claims
                    key = claim.key.unit
                    index, row = inputs[key]
                    try:
                        source = resolve_document(root, key)
                        previous = (
                            previous_document(ws, lot, old, prior or {}, root, row)
                            if selective
                            else None
                        )
                        doc, digest = parse_one(
                            root,
                            row,
                            run,
                            index,
                            previous,
                            old["generation"] if selective else None,
                        )
                        if (
                            len(doc["pages"]) != source["pages"]
                            or doc["source_digest"] != source["source_sha256"]
                            or any(
                                p["page_record"]["source_file_id"] != key
                                or p["page_record"]["source_mismatch"]
                                for p in doc["pages"]
                            )
                        ):
                            raise ValueError("Parse source mismatch")
                        result = dict(
                            key=doc["document_id"],
                            ordinal=index,
                            incomplete=any(not complete(page) for page in doc["pages"]),
                            digest=fingerprint(doc),
                            input=digest,
                            source={
                                k: source[k]
                                for k in (
                                    "source_sha256",
                                    "source_revision",
                                    "ocr_versions",
                                    "ocr_version",
                                )
                            },
                        )
                        stage(ws, cp, claim, doc, result)
                    except Exception as exc:
                        cp.fail(claim, type(exc).__name__)
                        raise
                    work.advance()
                work.finish(details=f"nuovi={work.done} riusati={reused} output={path}")
            progress.phase("Attivazione atomica Parsed e proiezioni")
            if verify_inputs(root) != rows:
                raise ValueError("Extract inventory changed during Parse")
            info = promote(ws, lot, root, inputs, run)
            write_json(str(pointer), info)
            pending.unlink()
        progress.finish(details=f"documenti={len(inputs)} riusati={reused} output={path}")
        return info
