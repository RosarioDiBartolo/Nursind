"""Check structural integrity; retain small extraction gaps as explicit warnings."""

import csv
from collections import Counter

from core.drive.io_json import load_json
from core.tools.consegna.resume_plan import document_audit, stage_status

MAX_MISSING_FRACTION = 0.05
MAX_UNRESOLVED_FRACTION = 0.15


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def inspect_stage(config, step, *, defer_gaps=False, paths=None):
    p = paths if paths is not None else config.paths
    report_path = {
        "scan": p.scan_report,
        "extract_documents": p.documents_report,
        "extract_events": p.events_report,
        "filter_midnight": p.filter_report,
        "pair_events": p.pairing_report,
        "enrich_shifts": p.enrichment_report,
        "summarize_shifts": p.summary_report,
    }[step]
    report = load_json(str(report_path))
    stats = report.get("stats", report)
    issues = list(report.get("issues", []))
    problems = []
    warnings = []
    gap_errors = warnings if defer_gaps else problems
    if report.get("status", "ok") not in {"ok", "warning"}:
        problems.append(f"report status: {report.get('status')}")
    if step == "scan":
        index = load_json(str(p.scan_included_index))
        if index.get("root_id") != config.drive_root_id:
            problems.append("scan root differs from configuration")
        if report.get("scan_errors") or stats.get("employee_failed") or not index.get("files"):
            problems.append("scan empty or incomplete")
    elif step == "extract_documents":
        audit = document_audit(config)
        indexed = load_json(str(p.documents_included_index))["files"]
        scan = load_json(str(p.scan_included_index))["files"]
        if indexed.keys() - scan.keys():
            problems.append("Documenti indicizzati estranei alla scansione attuale")
        total = max(audit["indexed_files"], 1)
        missing = [fid for fid, reason in audit["reasons"].items() if reason != "partial_document"]
        partial = len(audit["reasons"]) - len(missing)
        if missing:
            message = f"missing/invalid documents={len(missing)}/{total}"
            (gap_errors if len(missing) / total > MAX_MISSING_FRACTION else warnings).append(message)
        if partial:
            message = f"partial documents={partial}/{total}"
            (gap_errors if partial / total > MAX_UNRESOLVED_FRACTION else warnings).append(message)
        issues.extend({"file_id": fid, "code": reason} for fid, reason in audit["reasons"].items())
        if stats.get("failed"):
            message = f"document failures={stats['failed']}/{total}"
            (gap_errors if stats["failed"] / total > MAX_MISSING_FRACTION else warnings).append(
                message
            )
        if stats.get("interrupted"):
            problems.append("document extraction interrupted")
    elif step == "extract_events":
        pages, events = rows(p.pages_csv), rows(p.events_csv)
        if stats.get("files_error"):
            gap_errors.append(f"file processing errors={stats['files_error']}")
        bad = [
            r for r in pages if r.get("parse_error") or r.get("decision", "").startswith("error")
        ]
        unresolved = sum(max(1, len(r.get("parse_error", "").split(" | "))) for r in bad)
        considered = max(stats.get("rows_considered", 0), unresolved, 1)
        if bad:
            message = f"pages with gaps={len(bad)}; unresolved rows={unresolved}/{considered}"
            (gap_errors if unresolved / considered > MAX_UNRESOLVED_FRACTION else warnings).append(
                message
            )
            issues.extend(bad)
        zero = [
            r
            for r in pages
            if r.get("relevant_for_coverage", "").lower() == "true"
            and int(r.get("events_extracted") or 0) == 0
            and int(r.get("rows_considered") or 0) > 0
        ]
        zero = [r for r in zero if r.get("quality_state") not in {"EMPTY_VALID", "NON_ATTENDANCE"}]
        review = [r for r in pages if str(r.get("review_required", "")).lower() == "true"]
        if review:
            warnings.append(f"independent page review required={len(review)}/{len(pages)}")
            issues.extend(r for r in review if r not in bad and r not in zero)
        if zero:
            warnings.append(f"pages without events={len(zero)} (also possible absences)")
            issues.extend(r for r in zero if r not in bad)
        dropped = stats.get("events_dropped_missing_year_month", 0)
        if dropped:
            message = f"undated candidates={dropped}"
            (
                gap_errors
                if dropped / max(len(events) + dropped, 1) > MAX_MISSING_FRACTION
                else warnings
            ).append(message)
        if not events and stats.get("rows_considered", 0) > 0 and not (
            pages and all(r.get("quality_state") in {"EMPTY_VALID", "NON_ATTENDANCE"} for r in pages)
        ):
            gap_errors.append("no events extracted from relevant rows")
        if len(events) != stats.get("events_extracted") or len(pages) != stats.get("pages_total"):
            problems.append("CSV/report row count mismatch")
        ids = load_json(str(p.documents_included_index))["files"]
        if set(ids) - {r["source_file_id"] for r in pages}:
            problems.append("documents absent from pages.csv")
        if any(r["source_file_id"] not in ids for r in events):
            problems.append("unknown source file in events")
        if stats.get("pages_relevant", 0) and stats.get("coverage_ratio_relevant_pages", 1) < 0.30:
            warnings.append("row coverage below 30%; this is not an accuracy score")
    elif step == "filter_midnight":
        if stats.get("files_error"):
            problems.append("filter processing errors")
        raw, clean, removed = (
            rows(p.events_csv),
            rows(p.cleaned_events_csv),
            rows(p.removed_midnight_csv),
        )

        def signature(row):
            return tuple((key, row.get(key, "")) for key in raw[0]) if raw else ()

        if Counter(map(signature, raw)) != Counter(map(signature, clean)) + Counter(
            map(signature, removed)
        ):
            problems.append("filter does not preserve the exact input multiset")
        if (
            len(raw) != stats.get("rows_in")
            or len(clean) != stats.get("rows_out")
            or len(removed) != stats.get("rows_removed_midnight")
        ):
            problems.append("filter CSV/report counts differ")
        if any(
            r.get("event_time_hhmm") in {"00:00", "0:00", "24:00"}
            or r.get("event_ts", "").endswith("00:00:00")
            for r in clean
        ):
            problems.append("midnight remains in cleaned output")
    else:
        state = stage_status(config, step, {}, None, paths=paths)
        if state["run"]:
            problems.append(state["reason"])
        if stats.get("files_error") or stats.get("event_files_missing") or stats.get("event_files_error"):
            problems.append("File di input mancanti o in errore")
        if report.get("status") == "warning":
            warnings.append("Avvisi nel rapporto dello step")
    return dict(
        report=str(report_path), stats=stats, problems=problems, warnings=warnings, issues=issues
    )
