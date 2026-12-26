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
from core.workspace.parsed import STEP, active, inventory_token, promote, receipt_document, stage, staging
from core.semantic.parser_compatibility import PRESERVE_EVENT_SELECTORS, DATE_SELECTORS, ADDITION_SELECTORS, choose_patch, plan_document, CompatibilityPreviousDocument
from core.events.extraction.source_context import load_manifest_document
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
    declarations = settings.get("parser_patches", [])
    path, lot = location(root)
    ws = Workspace(path)
    pointer = root / "parsed/run_manifest.json"
    pending = pending_path(root)
    # Mixed document-scoped publications are intentionally distinct from the
    # baseline lot checkpoint ledger. Never reuse/relabel them through the
    # legacy all-document coordinator.
    if ((pointer.is_file() and load_json(str(pointer)).get('scoped_parser'))
            or (pending.is_file() and load_json(str(pending)).get('phase') == 'scoped')):
        raise ValueError('Scoped parser publication: explicit mixed-origin migration required')
    if ws.path.is_file():
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(ws.path.as_uri()+'?mode=ro', uri=True)) as db:
            if (db.execute("SELECT 1 FROM sqlite_master WHERE name='lots'").fetchone()
                    and active(db, lot).get('scoped_parser')):
                raise ValueError('Scoped parser publication: explicit mixed-origin migration required')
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
            prior = parser_manifest(root, old) if (selective or declarations) and old["generation"] else {}
            patch, patch_reason = None, "no_patch_requested"
            if declarations and not selective and mode == ExecutionMode.RESUME:
                if pointer.exists() and load_json(str(pointer)) == old:
                    patch, patch_reason = choose_patch(declarations, prior, run)
                else:
                    patch_reason = "unverified_prior_pointer"
            patch_attempt = dict(target=run["parser_fingerprint"], prior=old["generation"],
                                 patch=patch, fallback=patch_reason) if declarations else None
            saved_patch = attempt.get("parser_patch") if interrupted else None
            published_patch = old.get("parser", {}).get("parser_compatibility", {})
            if (saved_patch and old.get("parser",{}).get("parser_fingerprint") == run["parser_fingerprint"]
                    and old["parser"].get("rows_digest") == rows_digest
                    and all(published_patch.get(k) == v for k,v in saved_patch.items())):
                # Promotion committed before interruption. Verify receipt hashes
                # again, then atomically repair only the publication pointer.
                with ws.transaction() as db:
                    receipts = [json.loads(raw)["result"] for (raw,) in db.execute(
                        "SELECT result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
                        (lot,STEP))]
                    if (old["extract_inventory"] == inventory_token(db,lot)
                            and len(receipts) == len(rows)
                            and {r['key']:r['digest'] for r in receipts} == old['document_hashes']):
                        for result in receipts:
                            receipt_document(ws,db,lot,result)
                        write_json(str(pointer),old)
                        pending.unlink()
                        progress.finish(details="pubblicazione compatibile gia completata")
                        return old
            if interrupted and (attempt.get("parser_patch") != patch_attempt):
                raise ValueError("Parser patch changed during interrupted attempt")
            has_hold_declaration = isinstance(declarations, list) and any(
                isinstance(d, dict) and ('hold' in d or d.get('selector') in (DATE_SELECTORS | ADDITION_SELECTORS))
                for d in declarations)
            hold = patch.get('hold') if patch else None
            old_hold = ((old.get('parser', {}).get('parser_compatibility') or {}).get('patch') or {}).get('hold')
            if (has_hold_declaration or (old_hold and old_hold['pages'])) and not hold:
                raise ValueError("Protected parser patch unavailable; no fallback allowed")
            if old_hold and old_hold['pages'] and not set(old_hold['pages']).issubset(hold['pages']):
                raise ValueError("Protected parser pages need an explicit identity migration")
            if hold:
                with ws.transaction() as db:
                    if (ws._revision(db) != hold['workspace_revision']
                            or active(db, lot)['generation'] != hold['generation']
                            or recovery):
                        raise ValueError("Protected parser patch snapshot changed")
                    refs = {r[0] for r in db.execute("SELECT ref FROM pages WHERE lot=?", (lot,))}
                    if not (set(hold['pages']) | set(hold.get('date_changes', {})) | set(hold.get('additions', {}))).issubset(refs):
                        raise ValueError("Protected parser page missing")
            pending_record = {"phase": "sqlite", "selective": bool(selective), "parser_patch":patch_attempt}
            write_json(str(pending), pending_record)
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
                str(pending), dict(pending_record, planned=True)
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
                        compatibility = None
                        reuse_document = False
                        if patch and key not in recovery:
                            try:
                                baseline = previous_document(ws, lot, old, prior, root, row)
                                payload = load_manifest_document(row, input_dir=str(root / "documents"))
                                if baseline is not None and payload is not None:
                                    compatibility = plan_document(patch=patch, prior=prior, current=run,
                                        manifest=old, doc=baseline.doc, payload=payload, row=row,
                                        input_dir=str(root / "documents"))
                                    preserve_events = (patch["selector"] in PRESERVE_EVENT_SELECTORS
                                                       and compatibility["reason"] == "declared_patch")
                                    if compatibility["reuse"] or compatibility.get("hold") or preserve_events:
                                        previous = CompatibilityPreviousDocument(
                                            baseline.doc, compatibility, retain_event_evidence=preserve_events)
                                        if compatibility["mode"] in ("hold_document", "reuse_document"):
                                            with ws.transaction() as tx:
                                                reuse_document = not tx.execute(
                                                    "SELECT 1 FROM documents WHERE lot=? AND id=?",
                                                    (staging(lot),baseline.doc["document_id"])).fetchone()
                                            reuse_document = reuse_document and all(
                                                p['page_record'].get('_semantic_order') == (index << 32) + i
                                                for i,p in enumerate(baseline.doc['pages']))
                                            if reuse_document:
                                                doc, digest = baseline.doc, compatibility["input_fingerprint"]
                            except (OSError, KeyError, TypeError, ValueError):
                                compatibility = {"mode":"full","reason":"invalid_baseline_receipt","audit":[]}
                        if hold and (not compatibility or compatibility["reason"] != "declared_patch"):
                            raise StructuralParseError("protected_parser_baseline_unverified")
                        if not reuse_document:
                            doc, digest = parse_one(root,row,run,index,previous,
                                old["generation"] if previous else None,
                                **({"recovery": recovery[key]} if key in recovery else {}))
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
                        if patch:
                            result["parser_compatibility"] = compatibility or {
                                "mode":"full","reason":"missing_or_changed_source","audit":[]}
                        if reuse_document:
                            with ws.transaction(write=True) as tx:
                                receipt_document(ws, tx, lot, result)
                                cp.confirm(claim, result, db=tx)
                        else:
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
            if patch_attempt:
                with ws.transaction() as db:
                    decisions = {unit:json.loads(raw)["result"].get("parser_compatibility")
                                 for unit,raw in db.execute(
                                     "SELECT unit,result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed'",
                                     (lot,STEP))}
                run["parser_compatibility"] = dict(patch_attempt, documents=decisions)
            info = promote(ws, lot, root, inputs, run)
            write_json(str(pointer), info)
            pending.unlink()
        progress.finish(details=f"documenti={len(inputs)} {summary} output={pointer}")
        return info
