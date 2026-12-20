"""Audit existing source lots and identify necessary ordinary-pipeline work."""

from core.drive.io_json import load_json
from core.drive.scan.inventory import scan_index, read_inventory, identity
from core.drive.text_extraction_csv import load_text_extraction_rows
from core.pipeline.fingerprints import code_digest, fingerprint
from core.tools.consegna.coverage import extraction_errors


def document_audit(config):
    paths = config.paths
    scan = scan_index(paths.pipeline_root)
    if scan.get("root_id") != config.drive_root_id:
        raise ValueError(f"Scan root differs from config: {paths.scan_included_index}")
    included = load_json(str(paths.documents_included_index)).get("files", {}) \
        if paths.documents_included_index.is_file() else {}
    candidates, files, reasons = [], [], {}
    rows = load_text_extraction_rows(paths.documents_dir)
    for file_id, item in scan["files"].items():
        if item.get("type") == "folder":
            continue
        relative = (included.get(file_id, {}).get("outputs") or {}).get("doc_json")
        path = paths.documents_dir / relative if relative else None
        reason = None
        if path is None or not path.is_file():
            reason = "missing_document"
        elif rows.get(file_id, {}).get("doc_json") != relative:
            reason = "missing_or_inconsistent_csv"
        else:
            files.append(path)
            try:
                if extraction_errors(path):
                    reason = "partial_document"
            except (OSError, ValueError, KeyError, TypeError):
                reason = "invalid_document"
        if reason:
            candidates.append(file_id)
            reasons[file_id] = reason
    return {"file_ids": candidates, "reasons": reasons, "documents": files,
            "indexed_files": sum(item.get("type") != "folder" for item in scan["files"].values())}


def stage_files(config, step, audit):
    p = config.paths
    report = {
        "scan": p.scan_report, "extract_events": p.events_report,
        "filter_midnight": p.filter_report, "pair_events": p.pairing_report,
        "enrich_shifts": p.enrichment_report, "summarize_shifts": p.summary_report,
    }[step]
    if step == "scan":
        # An existing local inventory is the requested scope. Auxiliary scan
        # reports/indexes need not trigger another complete Drive traversal.
        return [], [p.scan_included_index, *([report] if report.is_file() else [])]
    if step == "extract_events":
        return [*audit["documents"], *p.documents_dir.glob("*.csv")], [p.events_csv, p.pages_csv, report]
    if step == "filter_midnight":
        return [p.events_csv], [p.cleaned_events_csv, p.removed_midnight_csv, report]
    if step == "pair_events":
        return [p.cleaned_events_csv], [*p.shifts_dir.glob("*.pairs.csv"), report]
    if step == "enrich_shifts":
        return list(p.shifts_dir.glob("*.pairs.csv")), [*p.enrichment_dir.glob("*.enriched.csv"), report]
    summary = p.summary_csv
    outputs = [summary, summary.with_suffix(".xlsx"), report]
    if config.step(step).get("format", "csv") == "json":
        outputs = [summary.with_suffix(".json"), report]
    return list(p.enrichment_dir.glob("*.enriched.csv")), outputs


def owned_outputs(config, step):
    """Files owned by one derived stage; old generations must not leak into new counts."""
    p = config.paths
    if step == "pair_events":
        return [*p.shifts_dir.glob("*.pairs.csv"), p.pairing_report]
    if step == "enrich_shifts":
        return [*p.enrichment_dir.glob("*.enriched.csv"), p.enrichment_report]
    if step == "summarize_shifts":
        return [p.summary_csv, p.summary_csv.with_suffix(".xlsx"),
                p.summary_csv.with_suffix(".json"), p.summary_report]
    return []


def implementation_files(config, step):
    core = config.repository_root / "src/core"
    location = {
        "scan": "drive/scan", "extract_events": "events/extraction",
        "filter_midnight": "events/filtering", "pair_events": "shifts/pairing",
        "enrich_shifts": "shifts/enrichment", "summarize_shifts": "shifts/summary",
    }[step]
    files = list((core / location).rglob("*.py"))
    if step == "extract_events":
        files.append(core / "parsing.py")
    if step in {"pair_events", "enrich_shifts"}:
        files.append(core / "shift_logic.py")
    return files


def file_stamps(files):
    return [[str(path), path.stat().st_size, path.stat().st_mtime_ns]
            for path in sorted(set(files)) if path.is_file()]


def stage_status(config, step, audit, saved):
    if step=="scan":
        data=read_inventory(config.paths.pipeline_root,strict=False,require_complete=False)
        good=bool(data and data['complete'] and data['root_id']==config.drive_root_id)
        return {'run':not good,'reason':'up_to_date' if good else 'missing_or_incomplete_inventory',
                'signature':identity(data) if data else None,'outputs':[]}
    inputs, outputs = stage_files(config, step, audit)
    code = implementation_files(config, step)
    signature = fingerprint([code_digest(code), config.step(step), file_stamps(inputs),
                             config.drive_root_id])
    reason = None
    if any(not path.is_file() for path in outputs):
        reason = "missing_output"
    elif saved:
        if saved.get("running"):
            reason = "previous_attempt_not_completed"
        elif saved.get("signature") != signature:
            reason = "changed_inputs_or_code"
        elif saved.get("outputs") != file_stamps(outputs):
            reason = "changed_outputs"
    elif step != "scan":
        required_time = max([path.stat().st_mtime_ns for path in inputs + code if path.is_file()],
                            default=0)
        if min(path.stat().st_mtime_ns for path in outputs) < required_time:
            reason = "older_than_inputs_or_code"
    if not reason:
        try:
            report = load_json(str(outputs[-1]))
            if step == "scan" and report.get("employee_failed", 0):
                reason = "incomplete_scan"
            if step != "scan":
                params = {"pair_events": {"max_gap_hours": 16.0, "keep_inferred_column": False},
                          "enrich_shifts": {"min_hours": 6.0, "include_holidays": True},
                          "summarize_shifts": {"min_hours": None, "year_start": None, "year_end": None}}
                for key, default in params.get(step, {}).items():
                    actual = report.get("inputs", {}).get(key, config.step(step).get(key, default))
                    if actual != config.step(step).get(key, default):
                        reason = "changed_parameters"
                processed = report.get("stats", {}).get("files_processed", 0)
                if step in {"pair_events", "enrich_shifts"} and processed > len(outputs) - 1:
                    reason = "missing_derived_files"
        except (OSError, ValueError, TypeError):
            reason = "invalid_report"
    return {"run": reason is not None, "reason": reason or "up_to_date",
            "signature": signature, "outputs": file_stamps(outputs)}
