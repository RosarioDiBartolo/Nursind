"""Atomic lot-scoped ingest and read-time reconciliation of the immutable submissions."""
import logging
from time import perf_counter
from collections import defaultdict
from contextlib import contextmanager

from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.batch import SUCCESS, evaluate
from core.integration.catalog import allowed_page, CLOSED, catalogue, conflict_anchor
from core.integration.revisions import previous, remember
from core.integration.validation import event_minute, incompatible, parser_status, proposals
from core.pipeline.task_store import run_lease
from core.pipeline.completion import track_progress

logger = logging.getLogger(__name__)

HISTORY = "integration/history.json"


@contextmanager
def current(root):
    if not (root / "events/pages.csv").is_file():
        raise ValueError(f"Artefatti eventi mancanti in {root}")
    logger.info("Artefatti | acquisizione lock Extract Events")
    with run_lease(root / "events/.event-writer.lock"):
        pages = catalogue(root)
        path = root / HISTORY
        history = load_json(str(path)) if path.exists() else []
        yield pages, history


def owner(page):
    return page["source_employee"] or page["source_file_id"]


def event_key(page, item):
    return owner(page), event_minute(item)


def protected_times(pages):
    index = defaultdict(set)
    for ref, view in track_progress(pages.items(), total=len(pages), stage="Integrazioni | indice eventi protetti"):
        for event in view["protected_events"]:
            index[owner(view["page"]), event["event_ts"][:16]].add(ref)
    return index


def classify(item, pages, times):
    ref = item["page_ref"]
    try:
        status = parser_status(item, pages.get(ref))
    except (ValueError, KeyError, OverflowError):
        return "conflicting"
    if status == "active" and item["kind"] == "event":
        if times.get(event_key(pages[ref]["page"], item), set()) - {ref}:
            return "conflicting"
    return status


def reconcile(pages, history, times):
    entries = [{**item, "status": classify(item, pages, times),
                "current_parser_run": pages.get(item["page_ref"], {}).get("page", {}).get("parser_run")}
               for item in track_progress(history, total=len(history), stage="Integrazioni | classificazione storico")]
    by_page, by_time = defaultdict(list), defaultdict(list)
    for item in track_progress(entries, total=len(entries), stage="Integrazioni | rilevazione conflitti"):
        if item["status"] != "active":
            continue
        ref = item["page_ref"]
        for other in by_page[ref]:
            if incompatible(item, other):
                item["status"] = other["status"] = "conflicting"
        by_page[ref].append(item)
        if item["kind"] == "event":
            by_time[event_key(pages[ref]["page"], item)].append(item)
    for simultaneous in by_time.values():
        if len(simultaneous) > 1:
            for item in simultaneous:
                item["status"] = "conflicting"
    return entries


def submit(root, path, *, ingest, strict=False, origin="ai_integration"):
    """Evaluate every row under the publication lock and commit one accepted batch."""
    if origin not in {"ai_integration", "manual_integration"}:
        raise ValueError("Invalid integration origin")
    with current(root) as (pages, history):
        rows = list(proposals(path))
        times = protected_times(pages)
        revisions = previous(root, {row["revision"] for _, row in rows})
        report, pending = evaluate(rows, pages, reconcile(pages, history, times),
                                   revisions, classify, event_key, times)
        rejected = sum(count for code, count in report["counts"].items() if code not in SUCCESS)
        blocked = bool(strict and rejected)
        persisted = 0
        if ingest and pending and not blocked:
            timestamp = utc_now()
            write_json(str(root / HISTORY), history + [
                dict(item, accepted_at=timestamp, source_origin=origin)
                for item in pending
            ])
            persisted = len(pending)
        return dict(report, action="ingest" if ingest else "validate", strict=strict,
                    total=len(rows), accepted=len(pending), rejected=rejected,
                    blocked=blocked, persisted=persisted)


def closed_by_integrations(view, active):
    targets = view["targets"]
    if not active or targets.keys() - active or view.get("pdf_row_targets", False) or view["validation"].get("issues"):
        return False
    explained = {"unmatched_punch_candidates", "uncertain_clock_signals"}
    events = [v for v in targets.values() if v["kind"] == "event"]
    if not events:
        return False
    conflicts = view["engine_conflicts"]
    if conflicts and all(any(conflict_anchor(v["evidence"], c) for v in events) for c in conflicts):
        explained.update({"conflicting_source_event", "parser_disagreement"})
    dropped = int(view["page"].get("events_dropped_missing_year_month") or 0)
    if dropped and dropped == len(events):
        explained.add("error_missing_year_month")
    return set(view["page"]["quality_reasons"].split(";")) <= explained


def snapshot(root):
    started = perf_counter()
    with current(root) as (pages, history):
        logger.info("Snapshot | riconciliazione di %d integrazioni", len(history))
        entries = reconcile(pages, history, protected_times(pages))
        active = defaultdict(set)
        effective_dates = defaultdict(dict)
        for item in entries:
            if item["status"] == "active":
                active[item["page_ref"]].add(item["target"])
                if item["kind"] in {"date", "period"}:
                    effective_dates[item["page_ref"]][item["line"] or "period"] = item["date"]
        parser = effective = 0
        review = []
        for ref, view in pages.items():
            page = view["page"]
            closed = page["quality_state"] in CLOSED
            parser += closed
            effective += closed
            if not allowed_page(page):
                continue
            remaining = view["targets"].keys() - active[ref]
            recovered = closed_by_integrations(view, active[ref])
            effective += recovered
            review.append({**view, "integrated_dates": effective_dates[ref], "open_targets": sorted(remaining),
                           "effective_complete": recovered})
        logger.info("Snapshot | %d pagine ammesse; salvataggio revisioni SQLite", len(review))
        remember(root, review)
        logger.info("Snapshot | completato (%.1fs)", perf_counter() - started)
        total = len(pages)
        coverage = dict(total_pages=total, parser_complete=parser, effective_complete=effective,
                        parser_ratio=parser / total if total else None,
                        effective_ratio=effective / total if total else None)
        return dict(coverage=coverage, pages=review, history=entries)

