"""Atomic lot-scoped ingest and read-time reconciliation of the immutable submissions."""
import logging
from time import perf_counter
from collections import defaultdict
from contextlib import contextmanager

from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.batch import SUCCESS, evaluate, resolved_parent
from core.integration.catalog import allowed_page, CLOSED, catalogue, conflict_anchor
from core.integration.revisions import previous, remember
from core.integration.review_policy import review_policies
from core.integration.spatial_reconciliation import spatial_reconciler
from core.integration.observation_contract import evaluate_v2
from core.integration.revision_engine import is_entity_revision
from core.integration.page_revisions import is_page_revision, reconcile_page_revisions, page_quality
from core.integration.observations import is_observation, evaluate_observations, reconcile_observations
from core.integration.validation import event_minute, incompatible, parser_status, proposals
from core.pipeline.task_store import run_lease
from core.pipeline.completion import track_progress

logger = logging.getLogger(__name__)

HISTORY = "integration/history.json"


@contextmanager
def current(root, *, review_pages=None):
    from core.semantic.source import parser_lock, current_parsed, pending_path
    has_parsed = (root / "parsed/run_manifest.json").is_file() or pending_path(root).exists()
    if not has_parsed and not (root / "events/pages.csv").is_file():
        raise ValueError(f"Artefatti eventi mancanti in {root}")
    logger.info("Artefatti | acquisizione lock parser")
    with run_lease(parser_lock(root) if has_parsed else root / "events/.event-writer.lock"):
        if has_parsed:
            from core.semantic.publication import read_documents
            info = current_parsed(root)
            pages = canonical_views(read_documents(root, "parsed", info), review_pages=review_pages)
        elif review_pages is not None:
            raise ValueError("Parsed Documents mancanti: eseguire parse_documents.py (oppure --recover-publication)")
        else:
            pages = catalogue(root)
        path = root / HISTORY
        history = load_json(str(path)) if path.exists() else []
        yield pages, history


def canonical_views(documents, *, review_pages=None):
    """Read the frozen integration context from the canonical parser publication."""
    result = {}
    for doc in documents:
        for page in doc["pages"]:
            ref = page["page_ref"]
            view = page["integration_context"]
            if ref in result or view["page"]["page_ref"] != ref:
                raise ValueError(f"Inconsistent canonical page: {ref}")
            result[ref] = view
            if review_pages is not None:
                review_pages[ref] = {k: page[k] for k in ('entities', 'gaps', 'geometry', 'integration_context')}
    return result


def owner(page):
    return page["source_employee"] or page["source_file_id"]


def collision_key(page, timestamp, direction):
    """A simultaneous entry and exit are distinct punches."""
    return owner(page), timestamp[:16], direction


def event_key(page, item):
    return collision_key(page, event_minute(item), item['direction'])


def protected_times(pages):
    index = defaultdict(set)
    for ref, view in track_progress(pages.items(), total=len(pages), stage="Integrazioni | indice eventi protetti"):
        for event in view["protected_events"]:
            index[collision_key(view["page"], event["event_ts"], event["event_kind"])].add(ref)
    return index


def classification(item, pages, times, *, assess=None):
    ref = item['page_ref']
    try:
        semantic = parser_status(item, pages.get(ref))
    except (ValueError, KeyError, OverflowError):
        semantic = 'conflicting'
    if semantic == 'active' and item['kind'] == 'event':
        if times.get(event_key(pages[ref]['page'], item), set()) - {ref}:
            semantic = 'conflicting'
    position = (assess or spatial_reconciler(pages))(item)
    # Current manual/legacy submissions may intentionally lack an anchor.
    # Replaying them on a changed context requires verifiable spatial evidence.
    needs_position = position['context_changed'] or bool(item.get('spatial_anchor'))
    blocked = needs_position and position['spatial_status'] != 'VALID'
    status = 'conflicting' if semantic == 'active' and blocked else semantic
    reasons = ['SEMANTIC_CONFLICT'] if semantic == 'conflicting' else []
    if blocked:
        reasons.append(position['spatial_status'])
    return {**position, 'semantic_status': semantic, 'status': status, 'conflict_reasons': reasons}


def classify(item, pages, times):
    return classification(item, pages, times)['status']


def reconcile(pages, history, times):
    assess = spatial_reconciler(pages)
    entries = [{**item, **classification(item, pages, times, assess=assess),
                "current_parser_run": pages.get(item["page_ref"], {}).get("page", {}).get("parser_run")}
               for item in track_progress(history, total=len(history), stage="Integrazioni | classificazione storico")
               if not is_page_revision(item) and not is_observation(item) and not is_entity_revision(item)]
    by_page, by_time = defaultdict(list), defaultdict(list)
    for item in track_progress(entries, total=len(entries), stage="Integrazioni | rilevazione conflitti"):
        if item["status"] != "active":
            continue
        ref = item["page_ref"]
        for other in by_page[ref]:
            if incompatible(item, other):
                for conflicting in (item, other):
                    conflicting['status'] = 'conflicting'
                    if 'INTEGRATION_CONFLICT' not in conflicting['conflict_reasons']:
                        conflicting['conflict_reasons'].append('INTEGRATION_CONFLICT')
        by_page[ref].append(item)
        if item["kind"] == "event":
            by_time[event_key(pages[ref]["page"], item)].append(item)
    for simultaneous in by_time.values():
        if len(simultaneous) > 1:
            for item in simultaneous:
                item["status"] = "conflicting"
                item["conflict_reasons"].append("TIME_CONFLICT")
    _check_dependencies(entries, pages)
    return entries


def _check_dependencies(entries, views):
    # Iterate to a fixed point: an active child may depend on a superseded parent.
    by_target = defaultdict(list)
    for item in track_progress(entries, total=len(entries), stage='Integrazioni | indice dipendenze'):
        by_target[item['page_ref'],item['target']].append(item)
    changed = True
    while changed:
        changed = False
        for item in track_progress(entries, total=len(entries), stage='Integrazioni | controllo dipendenze'):
            if item['status'] != 'active':
                continue
            for dep in item.get('dependencies', []):
                expected = item['date'][:7] if dep.startswith('period:') else item['date']
                try:
                    value = resolved_parent(views[item['page_ref']],dep)
                except (ValueError, KeyError):
                    value = None
                if value == expected or any(p['status'] in {'active','redundant'} and p['date']==expected
                         for p in by_target[item['page_ref'],dep]):
                    continue
                item['status'] = 'conflicting'
                item['conflict_reasons'].append('DEPENDENCY_UNRESOLVED')
                changed = True
                break


@contextmanager
def submission_session(root):
    """Reuse the catalogue and protected event index under one lot writer lease."""
    with current(root) as (pages, history):
        times = protected_times(pages)

        def submit_batch(path, *, ingest, strict=False, origin="ai_integration",
                         authorized=None, anchored_contract=False, batch_id=None):
            if origin not in {"ai_integration", "manual_integration"}:
                raise ValueError("Invalid integration origin")
            # AI admission cannot opt out through a direct caller or CLI.
            # Human operator submissions retain their explicit manual contract.
            anchored_contract = anchored_contract or origin == 'ai_integration'
            policies = review_policies(pages, history)
            if path.suffix.lower() == '.json':
                if not (root / 'parsed/run_manifest.json').is_file():
                    raise ValueError('Observations require canonical Parsed Documents')
                payload = load_json(str(path))
                if payload.get('schema') == 'nursind.observations.v2':
                    report, pending = evaluate_v2(payload, pages, history, origin, authorized)
                else:
                    report, pending = evaluate_observations(payload, pages, history, origin, authorized, policies=policies)
                total = len(report['results'])
            else:
                rows = list(proposals(path))
                revisions = previous(root, {row["revision"] for _, row in rows})
                report, pending = evaluate(rows, pages, reconcile(pages, history, times),
                                           revisions, classify, event_key, times, authorized=authorized,
                                           anchored_contract=anchored_contract, policies=policies)
                if any(is_entity_revision(i) for i in history):
                    from core.integration.revision_admission import guard_legacy
                    report,pending=guard_legacy(root,history,pending,report,origin)
                total = len(rows)
            rejected = sum(count for code, count in report["counts"].items() if code not in SUCCESS)
            blocked = bool(strict and rejected)
            persisted = 0
            if ingest and pending and not blocked:
                timestamp = utc_now()
                accepted = [dict(item, accepted_at=timestamp, source_origin=item.get('source_origin', origin),
                                 **({"batch_id": batch_id} if batch_id else {})) for item in pending]
                write_json(str(root / HISTORY), history + accepted)
                # Subsequent batches see only successfully persisted history.
                history.extend(accepted)
                persisted = len(accepted)
            return dict(report, action="ingest" if ingest else "validate", strict=strict,
                        total=total, accepted=len(pending), rejected=rejected,
                        blocked=blocked, persisted=persisted)

        yield submit_batch


def submit(root, path, **options):
    """Single CSV and distributed collect share the same transaction logic."""
    with submission_session(root) as submit_batch:
        return submit_batch(path, **options)


def closed_by_integrations(view, active, *, recovered_reasons=()):
    targets = view["targets"]
    if not active or targets.keys() - active or view.get("pdf_row_targets", False) or view["validation"].get("issues"):
        return False
    explained = {"unmatched_punch_candidates", "uncertain_clock_signals"}
    events = [v for v in targets.values() if v["kind"] == "event"]
    if not events:
        return False
    explained.update(recovered_reasons)
    conflicts = view["engine_conflicts"]
    if conflicts and all(any(conflict_anchor(v["evidence"], c) for v in events) for c in conflicts):
        explained.update({"conflicting_source_event", "parser_disagreement"})
    dropped = int(view["page"].get("events_dropped_missing_year_month") or 0)
    if dropped and dropped == len(events):
        explained.add("error_missing_year_month")
    return set(view["page"]["quality_reasons"].split(";")) <= explained


def snapshot(root, *, review_pages=None, documentary=False):
    started = perf_counter()
    with current(root, review_pages=review_pages) as (pages, history):
        logger.info("Snapshot | riconciliazione di %d integrazioni", len(history))
        entries = reconcile(pages, history, protected_times(pages))
        policies = review_policies(pages, history)
        page_revisions = reconcile_page_revisions(pages, history)
        revisions_by_page = defaultdict(list)
        for item in page_revisions:
            revisions_by_page[item['page_ref']].append(item)
        effective_dates = defaultdict(dict)
        by_page = defaultdict(list)
        for item in entries:
            by_page[item["page_ref"]].append(item)
            if item["status"] == "active":
                if item["kind"] in {"date", "period"}:
                    effective_dates[item["page_ref"]][item["line"] or "period"] = item["date"]
        revised_pages={}
        if any(is_entity_revision(i) for i in history):
            from core.integration.revision_admission import materialized
            revised_pages,_=materialized(root,history)
        parser = effective = 0
        review = []
        for ref, view in pages.items():
            page = view["page"]
            closed = page["quality_state"] in CLOSED
            parser += closed
            from core.semantic.gap_resolution import resolve_page
            if allowed_page(page):
                resolved, recovered = resolve_page(view, [], by_page[ref])
            else:
                resolved, recovered = set(), False
            quality = (revised_pages[ref]['quality'] if ref in revised_pages else
                       page_quality(page['quality_state'], recovered, revisions_by_page[ref]))
            if ref in revised_pages:
                resolved={g.get('integration_target') for g in revised_pages[ref]['gaps'] if g['status'] in {'RESOLVED','COVERED','REDUNDANT'}}
            effective += quality['effective_complete']
            if not documentary and not policies[ref]['can_review']:
                continue
            remaining = view["targets"].keys() - resolved
            review.append({**view, "row_refs": view.get("row_refs", {}), "review_policy": policies[ref], "integrated_dates": effective_dates[ref], "open_targets": sorted(remaining),
                           "effective_complete": quality['effective_complete'], "review_quality": quality})
        logger.info("Snapshot | %d pagine ammesse; salvataggio revisioni SQLite", len(review))
        remember(root, review)
        logger.info("Snapshot | completato (%.1fs)", perf_counter() - started)
        total = len(pages)
        coverage = dict(total_pages=total, parser_complete=parser, effective_complete=effective,
                        parser_ratio=parser / total if total else None,
                        effective_ratio=effective / total if total else None)
        result = dict(coverage=coverage, pages=review, history=entries, page_revisions=page_revisions,
                      observations=reconcile_observations(pages, history))
        if (root / "parsed/run_manifest.json").is_file():
            from core.semantic.publication import manifest
            result["parsed_generation"] = manifest(root, "parsed")["generation"]
        return result
