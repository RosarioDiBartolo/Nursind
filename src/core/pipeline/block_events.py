"""Version-aware, event-only execution of the indexed block."""
import logging
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from core.config import load_pipeline_config
from core.drive.io_json import load_json, write_json
from core.drive.text_extraction_csv import find_text_extraction_csvs, read_text_extraction_rows
from core.events.extraction.source_context import load_manifest_document
from core.events.extraction.selective_pages import count_complete_pages
from core.events.extraction.versioning import (
    MANIFEST_NAME, current_parser, document_fingerprint, parser_config, utc_now,
)
from core.pipeline.fingerprints import fingerprint
from core.pipeline.supervisor import select_lots
from core.pipeline.task_store import run_lease

log = logging.getLogger(__name__)
OUTPUTS = ("events.csv", "pages.csv", "page_evidence.jsonl", "review_queue.csv",
           "unresolved_evidence.csv", "extract_events.report.json")


def input_fingerprint(config):
    root = config.paths.documents_dir
    manifests = find_text_extraction_csvs(root)
    if not manifests:
        raise FileNotFoundError(f"No document manifests in {root}")
    rows = read_text_extraction_rows(manifests, hydrate_text=False)
    return fingerprint([document_fingerprint(
        row, load_manifest_document(row, input_dir=str(root)), str(root)) for row in rows])


def lot_plan(config, current, *, force=False, retry_incomplete=False, only_incomplete_pages=False):
    root = config.paths.events_dir
    if not find_text_extraction_csvs(config.paths.documents_dir):
        raise FileNotFoundError(f"No document manifests in {config.paths.documents_dir}")
    if (root / ".publication/pending.json").exists():
        return "interrupted_publication", {}
    if not all((root / name).is_file() for name in (*OUTPUTS, MANIFEST_NAME)):
        return "missing_or_legacy_outputs", {}
    try:
        manifest = load_json(str(root / MANIFEST_NAME))
        report = load_json(str(root / "extract_events.report.json"))
        if (not only_incomplete_pages
                and report.get("inputs", {}).get("parser_run", {}).get("run_id") != manifest["run_id"]):
            return "inconsistent_report", manifest
        settings = parser_config(config.step("extract_events").get("max_unmatched_examples_per_file", 5))
        if only_incomplete_pages:
            if manifest.get("status") not in {"complete", "incomplete"}:
                return "interrupted", manifest
            if manifest.get("input_fingerprint") != input_fingerprint(config):
                return "inputs_changed", manifest
            total, complete = count_complete_pages(root / "pages.csv")
            if total != manifest.get("stats", {}).get("pages_total"):
                return "invalid_artifacts", manifest
            if total == complete and not manifest.get("stats", {}).get("files_error"):
                return "no_incomplete_pages", manifest
            return "incomplete_pages", manifest
        if manifest.get("mixed_parser_versions"):
            return "mixed_parser_versions", manifest
        if manifest.get("parser_fingerprint") != fingerprint([current, settings]):
            return "parser_or_config_changed", manifest
        if force:
            return "forced", manifest
        if manifest.get("input_fingerprint") != input_fingerprint(config):
            return "inputs_changed", manifest
        stats = manifest.get("stats", {})
        if (stats.get("files_error") or stats.get("quality_states", {}).get("PARSER_ERROR")
                or (retry_incomplete and manifest.get("status") != "complete")):
            return "retry_incomplete", manifest
        if manifest.get("status") not in {"complete", "incomplete"}:
            return "interrupted", manifest
        # Deterministic parsing gaps are for human review, not endless retries.
        return "up_to_date", manifest
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return "invalid_artifacts", {}


def summarize(result):
    states = Counter()
    quality = Counter()
    totals = Counter()
    for lot in result["lots"]:
        states[lot["status"]] += 1
        stats = lot.get("stats", {})
        quality.update(stats.get("quality_states", {}))
        for key in ("files_total", "files_error", "pages_total", "pages_error",
                    "events_extracted", "review_pages", "parser_disagreement_pages",
                    "pages_retained", "pages_reparsed", "pages_checkpoint_reused"):
            totals[key] += stats.get(key, 0)
    result["summary"] = {"lots": dict(states), "totals": dict(totals), "quality_states": dict(quality)}
    return result


def run_block_events(block, *, only=(), start_from=None, dry_run=False,
                     force=False, retry_incomplete=False, only_incomplete_pages=False):
    block = Path(block).resolve()
    runs = select_lots(block, only=only, start_from=start_from)
    work = block / "Supervisione"
    work.mkdir(exist_ok=True)
    report_path = work / ("events-plan.json" if dry_run else "events-report.json")
    result = {"status": "planned" if dry_run else "running", "started_at": utc_now(), "lots": []}
    with run_lease(work / "coordinator.lock"):
        current = current_parser()
        result["parser"] = current
        for index, run in enumerate(runs, 1):
            item = {"folder": run["folder"], "status": "running"}
            result["lots"].append(item)
            try:
                config = load_pipeline_config(block / run["config"])
                if config.paths.pipeline_root != (block / run["artifacts"]).resolve():
                    raise ValueError("Config output differs from indexed lot")
                selective = only_incomplete_pages or config.step("extract_events").get("only_incomplete_pages", False)
                if selective and force:
                    raise ValueError("--force conflicts with --only-incomplete-pages")
                reason, manifest = lot_plan(config, current, force=force,
                                            retry_incomplete=retry_incomplete,
                                            only_incomplete_pages=selective)
                item["only_incomplete_pages"] = bool(selective)
                if selective and reason in {"incomplete_pages", "no_incomplete_pages"}:
                    total, complete = count_complete_pages(config.paths.pages_csv)
                    item["planned_pages"] = {"total": total, "retain": complete,
                                             "reprocess": total - complete}
                item["reason"] = reason
                log.info("%s/%s | %s | %s", index, len(runs), run["folder"], reason)
                if reason == "no_incomplete_pages":
                    item["status"] = "skipped_complete"
                elif dry_run or reason == "up_to_date":
                    item["status"] = ("planned" if reason != "up_to_date" else
                                      "up_to_date_with_gaps" if manifest.get("status") == "incomplete"
                                      else "up_to_date")
                else:
                    if current_parser() != current:
                        raise RuntimeError("Parser changed during block run; restart with the new version")
                    log_path = work / f"events-{index:03d}-{time.time_ns()}.log"
                    item["log"] = str(log_path)
                    write_json(str(report_path), summarize(result))
                    # Invalidate the existing supervisor's downstream checkpoint
                    # before publication; do not delete any derived artifacts.
                    state_path = config.paths.pipeline_root / ".supervisor/state.json"
                    saved = load_json(str(state_path)) if state_path.exists() else {}
                    saved["extract_events"] = {"running": True}
                    for step in ("filter_midnight", "pair_events", "enrich_shifts", "summarize_shifts"):
                        saved[step] = {"invalidated": True, "reason": "upstream_updated"}
                    write_json(str(state_path), saved)
                    with log_path.open("w", encoding="utf-8") as stream:
                        proc = subprocess.run(
                            [sys.executable, "-u", str(config.repository_root / "src/scripts/run_pipeline.py"),
                             "extract_events", "--config", str(config.config_path)]
                            + (["--only-incomplete-pages"] if selective else []),
                            cwd=config.repository_root, stdout=stream, stderr=subprocess.STDOUT)
                    if proc.returncode:
                        raise RuntimeError(f"extract_events exit={proc.returncode}; see {log_path}")
                    manifest = load_json(str(config.paths.events_dir / MANIFEST_NAME))
                    if manifest.get("code_fingerprint") != current["code_fingerprint"]:
                        raise RuntimeError("Published parser version differs from block version")
                    if manifest.get("status") not in {"complete", "incomplete"}:
                        raise RuntimeError("No complete publication")
                    from core.pipeline.supervisor import stage_plan
                    # The normal supervisor still owns its own freshness
                    # signature and will gate the derived steps before use.
                    try:
                        plan = stage_plan(config, "extract_events", None)
                        saved["extract_events"] = {"signature": plan["signature"], "outputs": plan["outputs"]}
                        write_json(str(state_path), saved)
                    except (OSError, ValueError, KeyError, TypeError):
                        pass  # Event-only runs do not require a scan index.
                    item["status"] = ("completed" if manifest["status"] == "complete"
                                      else "completed_with_gaps")
                    if manifest.get("stats", {}).get("files_error"):
                        item["status"] = "failed"
                    elif manifest.get("stats", {}).get("review_pages"):
                        item["status"] = "completed_with_gaps"
                item.update(run_id=manifest.get("run_id"),
                            parser_fingerprint=manifest.get("parser_fingerprint"),
                            stats=manifest.get("stats", {}),
                            mixed_parser_versions=bool(manifest.get("mixed_parser_versions")))
            except KeyboardInterrupt:
                item["status"] = "interrupted"
                result["status"] = "interrupted"
                break
            except Exception as exc:
                item.update(status="failed", error=f"{type(exc).__name__}: {exc}")
                log.error("%s | %s", run["folder"], exc)
            finally:
                write_json(str(report_path), summarize(result))
        if result["status"] != "interrupted":
            result["status"] = ("failed" if any(x["status"] == "failed" for x in result["lots"])
                                else "planned" if dry_run else
                                "completed_with_gaps" if any(x["status"].endswith("with_gaps")
                                                            for x in result["lots"]) else "completed")
        result["finished_at"] = utc_now()
        write_json(str(report_path), summarize(result))
    return result
