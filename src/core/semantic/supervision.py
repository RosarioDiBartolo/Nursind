"""Semantic stage planning and integrity gates for the existing block coordinators.

Canonical generations are never moved by the legacy replacement transaction.
Only derived shift files are mutable and scoped to the current filtered generation.
"""
from contextlib import nullcontext
from dataclasses import replace

from core.drive.io_json import load_json
from core.pipeline.fingerprints import code_digest, fingerprint, file_digest
from core.pipeline.supervisor_checks import inspect_stage
from core.semantic.downstream import current_effective, current_filtered
from core.semantic.merge import history_revision
from core.semantic.publication import generation, input_revision, manifest
from core.tools.consegna.resume_outputs import replace_stage
from core.tools.consegna.resume_plan import document_audit, file_stamps, stage_status

CANONICAL = ("parse_documents", "merge_integrations", "filter_midnight")
DERIVED = ("pair_events", "enrich_shifts", "summarize_shifts")
_REQUIRED = ("events.csv", "pages.csv", "gap_report.jsonl", "gap_summary.json")


def _projection(root, stage):
    if stage == "parsed":
        info = manifest(root, stage)
        if info["parser_revision"] != input_revision(root):
            raise ValueError("Parsed Documents is stale")
    elif stage == "effective":
        info = current_effective(root)
    else:
        info = manifest(root, "filtered")
        if current_filtered(root).name != info["generation"]:
            raise ValueError("Filtered generation changed during inspection")
    folder = generation(root, stage, info)
    names = (("events.cleaned.csv", "removed_midnight.csv", "filter_report.json")
             if stage == "filtered" else _REQUIRED + (("merge_report.json",) if stage == "effective" else ()))
    outputs = [root / stage / "run_manifest.json", *(folder / name for name in names)]
    if not all(path.is_file() for path in outputs):
        raise ValueError(f"Incomplete {stage} projection")
    return info, folder, outputs


def semantic_paths(config):
    """Reuse the existing shift/filter checks with generation-scoped paths."""
    p = config.paths
    root = p.pipeline_root
    _, effective, _ = _projection(root, "effective")
    _, filtered, _ = _projection(root, "filtered")
    base = root / "semantic_shifts" / filtered.name
    shifts, enrichment, aggregation = (base / name for name in ("shifts", "enrichment", "aggregation"))
    return replace(p, events_dir=effective, events_csv=effective / "events.csv",
                   cleaned_events_csv=filtered / "events.cleaned.csv",
                   removed_midnight_csv=filtered / "removed_midnight.csv",
                   filter_report=filtered / "filter_report.json",
                   shifts_dir=shifts, enrichment_dir=enrichment, aggregation_dir=aggregation,
                   pairing_report=shifts / "pair_employee_events.report.json",
                   enrichment_report=enrichment / "turni_enrichment.stats.json",
                   summary_csv=aggregation / "turni_employee_summary.csv",
                   summary_report=aggregation / "turni_employee_summary.report.json")


def semantic_stage_status(config, step, saved=None, *, audit=None):
    """Plan a semantic stage without writing or moving any artifacts."""
    root = config.paths.pipeline_root
    if step in DERIVED:
        try:
            return stage_status(config, step, {}, saved, paths=semantic_paths(config))
        except (OSError, ValueError, KeyError) as exc:
            return {"run": True, "reason": "upstream_unavailable", "detail": str(exc),
                    "signature": fingerprint([step, str(exc)]), "outputs": []}
    if step not in CANONICAL:
        raise ValueError(f"Unknown semantic stage: {step}")
    stage = dict(zip(CANONICAL, ("parsed", "effective", "filtered")))[step]
    action = "run"
    if step == "parse_documents":
        audit = document_audit(config) if audit is None else audit
        legacy = stage_status(config, "extract_events", audit, None)
        if legacy["run"] or not (root / "events/page_evidence.jsonl").is_file():
            return {**legacy, "run": True, "action": "run",
                    "reason": legacy["reason"] if legacy["run"] else "missing_parser_evidence"}
        # Existing valid legacy events can be projected without running the parser.
        action = "migrate"
    try:
        if stage == "parsed":
            inputs = [legacy["signature"], input_revision(root)]
        elif stage == "effective":
            parsed, _, _ = _projection(root, "parsed")
            inputs = [parsed["generation"], history_revision(root)]
        else:
            effective, _, _ = _projection(root, "effective")
            inputs = [effective["generation"]]
        core = config.repository_root / "src/core"
        modules = {"parsed": ("parsing.py", "convert.py", "models.py"),
                   "effective": ("merge.py", "gap_resolution.py", "anchors.py", "models.py"),
                   "filtered": ("downstream.py",)}[stage]
        code = [core / "semantic" / name for name in modules]
        if stage == "effective":
            code.extend((core / "integration").rglob("*.py"))
        if stage == "filtered":
            code.extend((core / "events/filtering").rglob("*.py"))
        signature = fingerprint([step, inputs, code_digest(code)])
        try:
            _, _, outputs = _projection(root, stage)
        except (OSError, ValueError, KeyError) as exc:
            return {"run": True, "reason": "missing_or_stale_projection", "detail": str(exc),
                    "signature": signature, "outputs": [], "action": action}
        stamps = file_stamps(outputs)
        reason = None
        if saved:
            if saved.get("running") or saved.get("invalidated"):
                reason = "previous_attempt_not_completed"
            elif saved.get("signature") != signature:
                reason = "changed_inputs_or_code"
            elif saved.get("outputs") != stamps:
                reason = "changed_outputs"
        return {"run": bool(reason), "reason": reason or "up_to_date",
                "signature": signature, "outputs": stamps, "action": action}
    except (OSError, ValueError, KeyError) as exc:
        return {"run": True, "reason": "upstream_unavailable", "detail": str(exc),
                "signature": fingerprint([step, str(exc)]), "outputs": [], "action": action}


def inspect_semantic_stage(config, step, *, defer_gaps=False):
    root = config.paths.pipeline_root
    if step == "parse_documents":
        info, folder, _ = _projection(root, "parsed")
        check = inspect_stage(config, "extract_events", defer_gaps=defer_gaps)
        if file_digest(folder / "events.csv") != file_digest(config.paths.events_csv):
            check["problems"].append("Parsed projection differs from parser events")
        check["generation"] = info["generation"]
        check["gap_report"] = str(folder / "gap_report.jsonl")
        return check
    if step == "merge_integrations":
        info, folder, _ = _projection(root, "effective")
        report_path = folder / "merge_report.json"
        report = load_json(str(report_path))
        counts = report["counts"]
        warnings = [f"Conflicting integrations: {counts['conflicting']}"] if counts.get("conflicting") else []
        return {"report": str(report_path), "stats": counts, "problems": [], "warnings": warnings,
                "issues": [], "generation": info["generation"], "gap_report": str(folder / "gap_report.jsonl")}
    return inspect_stage(config, step, defer_gaps=defer_gaps, paths=semantic_paths(config))


def semantic_replacement(config, step):
    if step in DERIVED:
        return replace_stage(config, step, paths=semantic_paths(config))
    return nullcontext()
