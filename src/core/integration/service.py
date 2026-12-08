"""Atomic lot-scoped ingest and read-time reconciliation of the immutable submissions."""
from collections import defaultdict
from contextlib import contextmanager

from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.catalog import ALLOWED, CLOSED, catalogue, conflict_anchor
from core.integration.validation import event_minute, incompatible, parser_status, prepare, proposals
from core.pipeline.task_store import run_lease

HISTORY = "integration/history.json"


@contextmanager
def current(root):
    if not (root / "events/pages.csv").is_file():
        raise ValueError(f"Artefatti eventi mancanti in {root}")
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
    for ref, view in pages.items():
        for event in view["protected_events"]:
            index[owner(view["page"]), event["event_ts"][:16]].add(ref)
    return index


def classify(item, pages, times):
    ref = item["page_ref"]
    status = parser_status(item, pages.get(ref))
    if status == "active" and item["kind"] == "event":
        if times.get(event_key(pages[ref]["page"], item), set()) - {ref}:
            return "conflicting"
    return status


def reconcile(pages, history, times):
    entries = [{**item, "status": classify(item, pages, times),
                "current_parser_run": pages.get(item["page_ref"], {}).get("page", {}).get("parser_run")}
               for item in history]
    by_page, by_time = defaultdict(list), defaultdict(list)
    for item in entries:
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


def submit(root, path, *, ingest):
    with current(root) as (pages, history):
        active = defaultdict(list)
        times = protected_times(pages)
        occupied = set()
        for item in reconcile(pages, history, times):
            if item["status"] == "active":
                active[item["page_ref"]].append(item)
                if item["kind"] == "event":
                    occupied.add(event_key(pages[item["page_ref"]]["page"], item))
        pending = []
        seen = {(r["page_ref"], r["target"], r["date"], r["time"], r["direction"]) for r in history}
        for number, row in proposals(path):
            try:
                item = prepare(row, pages)
                ref = item["page_ref"]
                identity = (ref, item["target"], item["date"], item["time"], item["direction"])
                if identity in seen:
                    raise ValueError("Integrazione già registrata o duplicata nel CSV")
                status = classify(item, pages, times)
                if status != "active":
                    raise ValueError(f"Elemento protetto o incompatibile ({status})")
                if any(incompatible(item, other) for other in active[ref]):
                    raise ValueError("Duplicato o conflitto con un'altra integrazione")
                if item["kind"] == "event":
                    key = event_key(pages[ref]["page"], item)
                    if key in occupied:
                        raise ValueError("Timbratura duplicata o conflittuale")
                    occupied.add(key)
                active[ref].append(item)
                seen.add(identity)
                pending.append(item)
            except ValueError as exc:
                raise ValueError(f"Riga {number}: {exc}") from exc
        if not pending:
            raise ValueError("CSV privo di integrazioni")
        if ingest:
            timestamp = utc_now()
            write_json(str(root / HISTORY), history + [dict(item, accepted_at=timestamp) for item in pending])
        return len(pending)


def closed_by_integrations(view, active):
    targets = view["targets"]
    if not active or targets.keys() - active or view["pdf_row_targets"] or view["validation"].get("issues"):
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
    with current(root) as (pages, history):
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
            if page["quality_state"] not in ALLOWED:
                continue
            remaining = view["targets"].keys() - active[ref]
            recovered = closed_by_integrations(view, active[ref])
            effective += recovered
            review.append({**view, "integrated_dates": effective_dates[ref], "open_targets": sorted(remaining),
                           "effective_complete": recovered})
        total = len(pages)
        coverage = dict(total_pages=total, parser_complete=parser, effective_complete=effective,
                        parser_ratio=parser / total if total else None,
                        effective_ratio=effective / total if total else None)
        return dict(coverage=coverage, pages=review, history=entries)

