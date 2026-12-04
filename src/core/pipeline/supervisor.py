"""Restartable, step-gated block execution using the ordinary pipeline CLI."""

import logging
from pathlib import Path
import subprocess
import sys
import time

from core.config import load_pipeline_config
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.runner import STEP_ORDER
from core.pipeline.task_store import run_lease
from core.pipeline.supervisor_checks import inspect_stage
from core.tools.consegna.resume_plan import document_audit, file_stamps, stage_status

log = logging.getLogger(__name__)
STAGES = STEP_ORDER[:4]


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
    if saved and not audit["file_ids"]:
        if saved.get("invalidated"):
            reason = "upstream_updated"
        elif saved.get("signature") and saved["signature"] != signature:
            reason = "code_or_settings_changed"
        elif saved.get("running"):
            reason = reason or "interrupted"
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


def supervise(block, *, only=(), start_from=None, dry_run=False):
    block = Path(block).resolve()
    runs = select_lots(block, only=only, start_from=start_from)
    work = block / "Supervisione"
    work.mkdir(exist_ok=True)
    result = {"status": "planned" if dry_run else "running", "lots": []}
    with run_lease(work / "coordinator.lock"):
        for run in runs:
            config = load_pipeline_config(block / run["config"])
            if config.paths.pipeline_root != (block / run["artifacts"]).resolve():
                raise ValueError("Config output differs from indexed lot")
            state_path = config.paths.pipeline_root / ".supervisor/state.json"
            saved = load_json(str(state_path)) if state_path.exists() else {}
            item = {
                "folder": run["folder"],
                "stages": [],
                "status": "planned" if dry_run else "running",
            }
            result["lots"].append(item)
            dirty = False
            try:
                hold_path = state_path.parent / "hold.json"
                if hold_path.exists() and not dry_run:
                    hold = load_json(str(hold_path))
                    raise RuntimeError(
                        f"Unresolved diagnostic hold: {hold_path}: {hold.get('reason')}"
                    )
                for step in STAGES:
                    current = stage_plan(config, step, saved.get(step))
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
                        for dependent in STAGES[STAGES.index(step) :]:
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
                        with log_path.open("w", encoding="utf-8") as stream:
                            proc = subprocess.run(
                                [
                                    sys.executable,
                                    "-u",
                                    str(config.repository_root / "src/scripts/run_pipeline.py"),
                                    step,
                                    "--config",
                                    str(execution_config),
                                ],
                                cwd=config.repository_root,
                                stdout=stream,
                                stderr=subprocess.STDOUT,
                            )
                        if proc.returncode:
                            raise RuntimeError(f"{step}: exit={proc.returncode}; log={log_path}")
                    check = inspect_stage(config, step)
                    record["check"] = check
                    for warning in check.get("warnings", []):
                        log.warning("%s | %s | %s", run["folder"], step, warning)
                    if check["problems"]:
                        raise RuntimeError(f"{step}: " + "; ".join(check["problems"]))
                    current = stage_plan(config, step, None)
                    saved[step] = {"signature": current["signature"], "outputs": current["outputs"]}
                    write_json(str(state_path), saved)
                    dirty |= execute
                item["status"] = (
                    "planned"
                    if dry_run
                    else "completed_with_warnings"
                    if any(r.get("check", {}).get("warnings") for r in item["stages"])
                    else "completed"
                )
            except (Exception, KeyboardInterrupt) as exc:
                item.update(status="blocked", error=f"{type(exc).__name__}: {exc}")
                result["status"] = "blocked"
                log.error("STOP %s: %s", run["folder"], exc)
                break
            finally:
                write_json(str(work / ("plan.json" if dry_run else "report.json")), result)
        if result["status"] != "blocked":
            result["status"] = (
                "planned"
                if dry_run
                else "completed_with_warnings"
                if any(r["status"] == "completed_with_warnings" for r in result["lots"])
                else "completed"
            )
        write_json(str(work / ("plan.json" if dry_run else "report.json")), result)
    return result
