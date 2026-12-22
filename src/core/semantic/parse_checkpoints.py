"""Resume Parse from S2 receipts; keep incomplete revisions private."""

import json
from pathlib import Path

from core.documents.checkpoint_runtime import resolve_document, STEP as EXTRACT
from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.events.extraction.page_checkpoint import _version
from core.events.extraction.source_context import normalize_source_doc_json
from core.events.extraction.versioning import new_run, parser_config
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.direct_parse import PreviousDocument, StructuralParseError, complete, parse_one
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


def plan(db, lot, inputs, run, recovery=None):
    recovery = recovery or {}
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
                fingerprint([index, row, receipt, recovery[key]]) if key in recovery else fingerprint([index, row, receipt]),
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
            # Validate assignment metadata here; resolve and verify files per document.
            rows = verify_inputs(root, check_files=False)
            if rows is None:
                raise ValueError("Missing S2 inventory")
            recovery = load_approved(root, lot)
            if not set(recovery).issubset({row["file_id"] for row in rows}):
                raise ValueError("Approved OCR recovery references unavailable documents")
            rows_digest = fingerprint([rows, recovery]) if recovery else fingerprint(rows)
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
                    and old["parser"].get("rows_digest") == rows_digest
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
                run["rows_digest"] = rows_digest
                if recovery:
                    run["ocr_recovery_revision"] = fingerprint(recovery)
                inputs = ordered_inputs(db, lot, rows)
                units = plan(db, lot, inputs, run, recovery)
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
            reused = counts.get("completed", 0)
            exhausted = counts.get("failed", 0)
            total = len(inputs) - reused - exhausted
            failures = set()
            pages_processed = pages_review = 0
            with progress_operation(
                f"Parse Documents | {lot} | riusati={reused}", total=total
            ) as work:
                while claims := cp.claim(STEP, defer_retries=failures):
                    (claim,) = claims
                    key = claim.key.unit
                    index, row = inputs[key]
                    try:
                        work.set_activity("verifica ricevuta e sorgente Extract")
                        try:
                            source = resolve_document(root, key)
                        except (OSError, KeyError, ValueError) as exc:
                            raise StructuralParseError("invalid_extract_source_or_receipt") from exc
                        work.set_activity("analisi layout ed evidenze")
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
                            **({"recovery": recovery[key]} if key in recovery else {}),
                        )
                        if (
                            sorted(int(p["page_record"]["page_no"]) for p in doc["pages"])
                            != list(range(1, source["pages"] + 1))
                        ):
                            raise StructuralParseError("incomplete_page_coverage")
                        if (
                            doc["source_digest"] != source["source_sha256"]
                            or any(
                                p["page_record"]["source_file_id"] != key
                                or p["page_record"]["source_mismatch"]
                                for p in doc["pages"]
                            )
                        ):
                            raise StructuralParseError("parse_source_mismatch")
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
                        work.set_activity("scrittura checkpoint Parsed")
                        stage(ws, cp, claim, doc, result)
                        pages_processed += len(doc["pages"])
                        pages_review += sum(
                            p["quality"]["functional_state"] in {"REVIEW_REQUIRED", "BLOCKED"}
                            for p in doc["pages"]
                        )
                    except Exception as exc:
                        code = str(exc) if isinstance(exc, StructuralParseError) else type(exc).__name__
                        cp.fail(claim, code)
                        failures.add(key)
                    work.advance()
                failed = exhausted + len(failures)
                summary = (
                    f"checkpoint nuovi={work.done - len(failures)} riusati={reused} "
                    f"falliti={failed} limite_retry={exhausted} in_coda={total - work.done} "
                    f"pagine_processate={pages_processed} pagine_review={pages_review}"
                )
                work.finish(status="partial" if failed or work.done < total else None,
                            details=f"{summary} checkpoint={path}")
            if failed or work.done < total:
                raise ValueError(
                    f"Parse parziale | {summary} | checkpoint={path}. "
                    "Correggere gli errori e riprendere; invalidare i checkpoint al limite di retry."
                )
            progress.phase("Attivazione atomica Parsed e proiezioni")
            if verify_inputs(root, check_files=False) != rows or load_approved(root, lot) != recovery:
                raise ValueError("Extract inventory changed during Parse")
            info = promote(ws, lot, root, inputs, run)
            write_json(str(pointer), info)
            pending.unlink()
        progress.finish(details=f"documenti={len(inputs)} {summary} output={pointer}")
        return info
