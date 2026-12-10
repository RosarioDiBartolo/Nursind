"""Resume the original Blocco 1 source lots, reusing canonical documents and stages."""

from dataclasses import replace
from pathlib import Path
import logging
import time

from core.config import load_pipeline_config
from core.documents.runtime import run_extraction
from core.drive.io_json import load_json, write_json
from core.pipeline.runner import STEP_ORDER, SEMANTIC_STEP_ORDER
from core.pipeline.steps import STEP_ACTIONS, build_extract_documents_options
from core.pipeline.task_store import run_lease
from core.tools.consegna.scopes import GROUPS
from core.tools.consegna.resume_plan import document_audit, stage_status
from core.tools.consegna.resume_outputs import replace_stage

logger = logging.getLogger(__name__)


def source_lots(block):
    for group, (_, lots) in GROUPS.items():
        for lot in lots:
            output = (block / group / lot).resolve()
            if not output.is_relative_to(block):
                raise ValueError("Output outside the selected block")
            path = output.parent / "pipeline.json" if output.name == "artifacts" else output / "pipeline.json"
            config = replace(load_pipeline_config(path), output_dir_stem=output)
            yield group, lot, config


def resume_block(block, *, plan_only=False, extract_workers=None, through="summarize_shifts", semantic=False):
    block = Path(block).resolve()
    work = block / ("Ripresa semantica" if semantic else "Ripresa selettiva")
    work.mkdir(exist_ok=True)
    final = {"block": str(block), "policy": "reuse_local_scan_and_usable_canonical_documents",
             "status": "planned" if plan_only else "running", "lots": [], "started": time.time()}
    order = SEMANTIC_STEP_ORDER if semantic else STEP_ORDER
    stages = order[:order.index(through) + 1]
    if semantic:
        final["semantic"] = True
        from core.semantic.supervision import semantic_stage_status, semantic_replacement, inspect_semantic_stage
        from core.semantic.pipeline import run as run_semantic
        from core.semantic.parsing import publish_parsed
    with run_lease(work / "coordinator.lock"):
        for group, lot, config in source_lots(block):
            state_path = config.paths.pipeline_root / (".pipeline-resume-semantic/state.json" if semantic else ".pipeline-resume/state.json")
            saved = load_json(str(state_path)) if state_path.is_file() else {}
            item = {"group": group, "lot": lot, "output": str(config.paths.pipeline_root),
                    "stages": [], "status": "planned" if plan_only else "running"}
            final["lots"].append(item)
            logger.info("LOT %s / %s", group, lot or "principale")
            dirty = False
            try:
                scan = stage_status(config, "scan", {}, saved.get("scan"))
                item["stages"].append({"stage": "scan", **scan})
                if scan["run"] and not plan_only:
                    STEP_ACTIONS["scan"](config, False)
                dirty = scan["run"]
                if not config.paths.scan_included_index.is_file():
                    item["status"] = "needs_scan"
                    continue
                audit = document_audit(config)
                item["indexed_files"] = audit["indexed_files"]
                item["documents_to_recover"] = audit["reasons"]
                if "extract_documents" in stages:
                    selected = audit["file_ids"]
                    item["stages"].append({"stage": "extract_documents", "run": bool(selected),
                                           "selected_files": len(selected)})
                    if selected and not plan_only:
                        options = replace(build_extract_documents_options(config, False),
                                          file_ids=tuple(selected), limit=0,
                                          reprocess_included=False, reprocess_excluded=False,
                                          preserve_existing_on_failure=True)
                        if extract_workers:
                            options = replace(options, extract_workers=extract_workers,
                                              max_in_flight=2 * extract_workers)
                        options = replace(options, ocr=replace(options.ocr, enabled=True))
                        report = run_extraction(options, configure_logging=False, return_report=True)
                        item["recovery_stats"] = report["stats"]
                        if report["status"] == "interrupted":
                            raise KeyboardInterrupt
                        audit = document_audit(config)
                        item["remaining_documents"] = audit["reasons"]
                    dirty = dirty or bool(selected)
                for step in stages:
                    if step in {"scan", "extract_documents"}:
                        continue
                    def plan(state):
                        if semantic:
                            return semantic_stage_status(config, step, state, audit=audit)
                        return stage_status(config, step, audit, state)
                    current = plan(saved.get(step))
                    execute = dirty or current["run"]
                    item["stages"].append({"stage": step, **current, "run": execute,
                                           "reason": "upstream_updated" if dirty else current["reason"]})
                    if execute and not plan_only:
                        logger.info("RUN %s / %s: %s", group, lot or "principale", step)
                        saved[step] = {"signature": current["signature"], "running": True}
                        write_json(str(state_path), saved)
                        transaction = semantic_replacement(config, step) if semantic else replace_stage(config, step)
                        with transaction:
                            if semantic:
                                if step == "parse_documents" and current.get("action") == "migrate" and not dirty:
                                    publish_parsed(config.paths.pipeline_root)
                                else:
                                    run_semantic(config, [step])
                                check = inspect_semantic_stage(config, step, defer_gaps=True)
                                item["stages"][-1]["check"] = check
                                if check["problems"]:
                                    raise RuntimeError(f"{step}: " + "; ".join(check["problems"]))
                            else:
                                STEP_ACTIONS[step](config, False)
                            current = plan({})
                            if current["run"]:
                                raise RuntimeError(f"Stage outputs are incomplete: {step}: {current['reason']}")
                    else:
                        logger.info("%s %s / %s: %s", "PLAN RUN" if execute else "SKIP",
                                    group, lot or "principale", step)
                    if not plan_only:
                        saved[step] = {"signature": current["signature"], "outputs": current["outputs"]}
                        write_json(str(state_path), saved)
                    dirty = dirty or execute
                if not plan_only:
                    saved["scan"] = stage_status(config, "scan", audit, {})
                    write_json(str(state_path), saved)
                    report = load_json(str(config.paths.events_report)) if config.paths.events_report.is_file() else {}
                    stats = report.get("stats", {})
                    item["event_issues"] = {key: stats.get(key, 0) for key in ("files_error", "pages_error")}
                    item["status"] = "warning" if audit["file_ids"] or any(item["event_issues"].values()) else "completed"
            except KeyboardInterrupt:
                item["status"] = "interrupted"
                final["status"] = "interrupted"
                write_json(str(work / "report.json"), final)
                raise
            except Exception as exc:
                item["status"] = "failed"
                item["error"] = f"{type(exc).__name__}: {exc}"
                logger.exception("Failed lot %s / %s", group, lot)
            finally:
                write_json(str(work / ("plan.json" if plan_only else "report.json")), final)
        final["finished"] = time.time()
        if not plan_only:
            final["status"] = "warning" if any(item["status"] != "completed" for item in final["lots"]) else "completed"
        write_json(str(work / ("plan.json" if plan_only else "report.json")), final)
    return final
