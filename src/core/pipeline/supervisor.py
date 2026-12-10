"""Restartable, step-gated block execution using the ordinary pipeline CLI."""

import logging
from pathlib import Path
from contextlib import nullcontext
import subprocess
import sys
import time

from core.config import load_pipeline_config
from core.drive.io_json import load_json, write_json
from core.drive.text_extraction_csv import load_text_extraction_rows
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.runner import STEP_ORDER, SEMANTIC_STEP_ORDER
from core.pipeline.task_store import run_lease
from core.pipeline.supervisor_census import census_scopes, scan_differences
from core.tools.consegna.resume_outputs import replace_stage
from core.pipeline.supervisor_checks import inspect_stage
from core.pipeline.supervisor_review import export_review
from core.tools.consegna.resume_plan import document_audit, file_stamps, stage_status

log = logging.getLogger(__name__)
STAGES = STEP_ORDER


def stage_plan(config, step, saved):
    if step != "extract_documents":
        audit = document_audit(config) if step == "extract_events" else {}
        return stage_status(config, step, audit, saved)
    p = config.paths
    inputs = [p.scan_included_index]
    outputs = [p.documents_included_index, p.documents_report, *p.documents_dir.glob("*.csv")]
    audit = document_audit(config)
    outputs += audit["documents"]
    signature = fingerprint(
        [
            file_stamps(inputs),
            config.step(step),
            code_digest((config.repository_root / "src/core/documents").rglob("*.py")),
        ]
    )
    reason = "missing_documents" if audit["file_ids"] else None
    if any(not f.is_file() for f in outputs):
        reason = "missing_output"
    if saved:
        if saved.get("invalidated"):
            reason = "upstream_updated"
        elif saved.get("signature") and saved["signature"] != signature:
            reason = "code_or_settings_changed"
        elif saved.get("running"):
            reason = "interrupted"
        elif saved.get("outputs") != file_stamps(outputs):
            reason = reason or "outputs_changed"
    return {
        "run": bool(reason),
        "reason": reason or "up_to_date",
        "signature": signature,
        "outputs": file_stamps(outputs),
    }


def select_lots(block, *, only=(), start_from=None):
    block = Path(block).resolve()
    runs = load_json(str(block / "indice.json"))["runs"]
    if only:
        for name in only:
            if not any(r["folder"].upper().startswith(name.upper()) for r in runs):
                raise ValueError(f"Unknown lot: {name}")
        runs = [r for r in runs if any(r["folder"].upper().startswith(n.upper()) for n in only)]
    if start_from:
        position = next(
            (i for i, r in enumerate(runs) if r["folder"].upper().startswith(start_from.upper())),
            None,
        )
        if position is None:
            raise ValueError(f"Unknown start lot: {start_from}")
        runs = runs[position:]
    return runs


def supervise(block, *, only=(), start_from=None, dry_run=False, defer_gaps=False, through='summarize_shifts', semantic=False):
    block = Path(block).resolve()
    index = load_json(str(block / "indice.json"))
    scopes = census_scopes(block, index)
    runs = index["runs"]
    order = SEMANTIC_STEP_ORDER if semantic else STAGES
    stages = order[:order.index(through) + 1]
    runs = select_lots(block, only=only, start_from=start_from)
    work = block / ("Supervisione semantica" if semantic else "Supervisione")
    work.mkdir(exist_ok=True)
    result = {"status": "planned" if dry_run else "running", "lots": []}
    if semantic:
        result["semantic"] = True
        from core.semantic.supervision import semantic_stage_status, inspect_semantic_stage, semantic_replacement
    with run_lease(work / "coordinator.lock"):
        for run in runs:
            config = load_pipeline_config(block / run["config"])
            if scopes and run["drive_root_id"] != config.drive_root_id:
                raise ValueError("Config root differs from census")
            if config.paths.pipeline_root != (block / run["artifacts"]).resolve():
                raise ValueError("Config output differs from indexed lot")
            state_path = config.paths.pipeline_root / (".supervisor-semantic/state.json" if semantic else ".supervisor/state.json")
            saved = load_json(str(state_path)) if state_path.exists() else {}
            item = {
                "folder": run["folder"],
                "stages": [],
                "status": "planned" if dry_run else "running",
            }
            result["lots"].append(item)
            dirty = False
            step = "preparazione"
            try:
                hold_path = state_path.parent / "hold.json"
                if hold_path.exists() and not dry_run:
                    hold = load_json(str(hold_path))
                    if defer_gaps:
                        item["deferred_hold"] = hold
                    else:
                        raise RuntimeError(
                            f"Unresolved diagnostic hold: {hold_path}: {hold.get('reason')}"
                        )
                for step in stages:
                    semantic_step = semantic and step not in {"scan", "extract_documents"}
                    plan = semantic_stage_status if semantic_step else stage_plan
                    current = plan(config, step, saved.get(step))
                    if scopes and step == "scan" and not current["run"]:
                        paths = config.paths
                        if not paths.scan_filtered_index.is_file() or not paths.scan_report.is_file():
                            current.update(run=True, reason="missing_scan_output")
                        else:
                            differences = scan_differences(paths, scopes[config.drive_root_id])
                            if any(issue["requires_rescan"] for issue in differences):
                                current.update(run=True, reason="scan_differs_from_census")
                    if defer_gaps and step == "extract_documents" and current["reason"] == "missing_documents" and not dirty:
                        paths = config.paths
                        if paths.documents_report.is_file() and paths.documents_included_index.is_file():
                            source = load_json(str(paths.scan_included_index))
                            indexed = load_json(str(paths.documents_included_index))
                            expected = {k for k, v in source["files"].items() if v.get("type") != "folder"}
                            excluded = load_json(str(paths.documents_excluded_index)) if paths.documents_excluded_index.is_file() else {}
                            supplied = set(indexed["files"])
                            rejected = set(excluded.get("files", {}))
                            if (indexed["root_id"] == source["root_id"] == excluded.get("root_id")
                                    and expected and supplied and not (supplied & rejected)
                                    and expected == supplied | rejected
                                    and supplied == set(load_text_extraction_rows(paths.documents_dir))):
                                current.update(run=False, reason="reuse_existing_documents_for_first_pass")
                    execute = dirty or current["run"]
                    log.info(
                        "%s | %s | %s (%s)",
                        run["folder"],
                        step,
                        "RUN" if execute else "CHECK",
                        current["reason"],
                    )
                    record = {"step": step, "execute": execute, **current}
                    item["stages"].append(record)
                    if dry_run:
                        if execute:
                            break  # Later inputs do not exist yet; do not pretend to validate them.
                        continue
                    if execute:
                        # Invalidate downstream checkpoints before launching; artifacts remain for diagnosis.
                        for dependent in order[order.index(step) :]:
                            saved[dependent] = {"invalidated": True, "reason": "upstream_updated"}
                        saved[step] = {"running": True, "signature": current["signature"]}
                        write_json(str(state_path), saved)
                        log_path = (
                            work
                            / f"{runs.index(run):02d}-{Path(run['config']).parent.name}-{step}-{time.time_ns()}.log"
                        )
                        record["log"] = str(log_path)
                        execution_config = block / run["config"]
                        if step == "extract_documents":
                            audit = document_audit(config)
                            selected = audit["file_ids"]
                            # Changed extraction settings/code require all source files.
                            if (
                                dirty
                                or current["reason"]
                                in {"code_or_settings_changed", "upstream_updated"}
                                or not selected
                            ):
                                selected = list(
                                    load_json(str(config.paths.scan_included_index))["files"]
                                )
                            if selected:
                                payload = load_json(str(execution_config))
                                payload.setdefault("pipeline", {})["base_output_dir"] = str(
                                    config.paths.pipeline_root
                                )
                                settings = payload.setdefault("steps", {}).setdefault(step, {})
                                settings.update(
                                    file_ids=selected,
                                    reprocess_included=False,
                                    reprocess_excluded=False,
                                    task_engine=True,
                                    preserve_existing_on_failure=True,
                                    limit=0,
                                    flush_every=1,
                                )
                                execution_config = state_path.parent / "execution.json"
                                write_json(str(execution_config), payload)
                                record["selected_file_ids"] = selected
                        write_json(str(work / "report.json"), result)
                        if semantic_step:
                            transaction = semantic_replacement(config, step)
                        else:
                            transaction = nullcontext() if step in {'extract_documents', 'extract_events'} else replace_stage(config, step)
                        if semantic_step and step == "parse_documents" and current.get("action") == "migrate" and not dirty:
                            command = [sys.executable, "-u", str(config.repository_root / "src/scripts/migrate_semantic.py"),
                                       "--artifacts", str(config.paths.pipeline_root)]
                        else:
                            command = [sys.executable, "-u", str(config.repository_root / "src/scripts/run_pipeline.py"),
                                       *(["--semantic-v2"] if semantic else []), step, "--config", str(execution_config)]
                        with transaction, log_path.open("w", encoding="utf-8") as stream:
                            proc = subprocess.run(
                                command,
                                cwd=config.repository_root,
                                stdout=stream,
                                stderr=subprocess.STDOUT,
                            )
                            if proc.returncode:
                                raise RuntimeError(f"{step}: exit={proc.returncode}; log={log_path}")
                    if semantic_step:
                        check = inspect_semantic_stage(config, step, defer_gaps=defer_gaps)
                    else:
                        check = inspect_stage(config, step, defer_gaps=True) if defer_gaps else inspect_stage(config, step)
                    if scopes and step == "scan":
                        differences = scan_differences(config.paths, scopes[config.drive_root_id])
                        check["issues"].extend(differences)
                        if differences:
                            check["warnings"].append(f"File da verificare nel censimento: {len(differences)}")
                        if any(issue["requires_rescan"] for issue in differences):
                            check["problems"].append("Scansione diversa dal censimento dopo il controllo")
                    record["check"] = check
                    for warning in check.get("warnings", []):
                        log.warning("%s | %s | %s", run["folder"], step, warning)
                    if check["problems"]:
                        raise RuntimeError(f"{step}: " + "; ".join(check["problems"]))
                    current = plan(config, step, None)
                    saved[step] = {"signature": current["signature"], "outputs": current["outputs"]}
                    write_json(str(state_path), saved)
                    dirty |= execute
                item["status"] = (
                    "planned"
                    if dry_run
                    else "completed_with_warnings"
                    if item.get("deferred_hold") or any(r.get("check", {}).get("warnings") for r in item["stages"])
                    else "completed"
                )
            except KeyboardInterrupt:
                item.update(status="interrupted", interrupted_step=step)
                result["status"] = "interrupted"
                log.warning("%s | %s | Interruzione da tastiera. Per riprendere, rilancia lo stesso comando.", run["folder"], step)
                break
            except Exception as exc:
                item.update(status="blocked", error=f"{type(exc).__name__}: {exc}")
                result["status"] = "blocked"
                log.error("STOP %s: %s", run["folder"], exc)
                if not defer_gaps:
                    break
            finally:
                write_json(str(work / ("plan.json" if dry_run else "report.json")), result)
        if result["status"] not in {"blocked", "interrupted"}:
            result["status"] = (
                "planned"
                if dry_run
                else "completed_with_warnings"
                if any(r["status"] == "completed_with_warnings" for r in result["lots"])
                else "completed"
            )
        write_json(str(work / ("plan.json" if dry_run else "report.json")), result)
        if defer_gaps and not semantic and not dry_run and result["status"] != "interrupted":
            export_review(block, runs, result, work / "lacune_da_rivedere.csv")
    return result
