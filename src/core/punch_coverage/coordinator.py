"""M3 page-centric iterative shadow coordinator with bounded, resumable attempts."""

from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from time import monotonic
import json
import logging

from core.pipeline.fingerprints import fingerprint, code_digest, file_digest
from core.pipeline.task_store import run_lease
from core.punch_coverage.audit import _publish
from core.punch_coverage.contract import Identity
from core.punch_coverage.recovery import (
    AttemptCache,
    plan_page,
    execute_plan,
    strategy_version,
    local_reader_version,
    verify_record,
    _source,
    _observed,
    _verified_prior,
)
from core.punch_coverage.recovery_contract import Budget, Limitation
from core.punch_coverage.coordinator_journal import Journal

logger = logging.getLogger(__name__)
SCHEMA = "nursind.punch_coordinator.shadow.v1"
POLICY = "m3.shadow.1"
TERMINAL = (
    "HOLD_LIMITATION",
    "HOLD_REVIEW",
    "HOLD_EVIDENCE",
    "HOLD_FAILED",
    "HOLD_UNCERTAIN_INTERRUPTED",
    "STOP_NO_PROGRESS",
    "STOP_BUDGET",
)
DONE = ("candidate", "no_gain", "ambiguous")


@dataclass(frozen=True)
class RunBudget:
    """Global admissions; elapsed time is checked between requests, not a hard OCR timeout."""

    max_attempts: int = 128
    max_live_roi_cells: int = 16
    max_live_pixels: int = 2_400_000
    max_elapsed_ms: int = 120_000
    max_rounds_per_page: int = 8
    max_no_progress: int = 3
    retry_geometry_failures: int = 1

    def __post_init__(self):
        if any(type(x) is not int or x < 0 for x in asdict(self).values()):
            raise ValueError("invalid_run_budget")


@dataclass(frozen=True)
class PageInput:
    identity: Identity
    layout: dict
    record: dict
    source: Path
    limitation: Limitation | None = None

    def manifest(self):
        verify_record(self.record, self.identity, self.layout)
        if self.limitation:
            self.limitation.verify_identity(self.identity)
        _source(self.source, self.identity)
        return dict(
            identity=self.identity.record(),
            layout_digest=fingerprint(self.layout),
            record_digest=fingerprint(self.record),
            limitation=self.limitation.record() if self.limitation else None,
        )


def version():
    return code_digest(
        Path(__file__).parent / n for n in ("coordinator.py", "coordinator_journal.py")
    )


def manifest_for(pages, run_budget, page_budget, reader_version, allow_reread, provenance):
    if not 1 <= len(pages) <= 64:
        raise ValueError("bounded_page_selection")
    descriptors = [p.manifest() for p in pages]
    if len({x["identity"]["page_key"] for x in descriptors}) != len(descriptors):
        raise ValueError("duplicate_page_identity")
    value = dict(
        schema=SCHEMA,
        policy=POLICY,
        implementation=version(),
        recovery_implementation=strategy_version(),
        reader_version=reader_version,
        allow_reread=bool(allow_reread),
        run_budget=asdict(run_budget),
        page_budget=asdict(page_budget),
        provenance=provenance,
        pages=descriptors,
    )
    return dict(id=fingerprint(value), **value)


def _support(record, request, attempt):
    """Only candidate support, never proof of absence, completeness, date or event."""
    observation = attempt["after"]["observation"]
    kind = observation["kind"]
    if attempt["receipt"]["outcome"] != "candidate":
        return None
    if kind == "existing_layout_review":
        subtype = "EXISTING_EVIDENCE"
        novel = False
        value = observation["observations"]
    elif kind == "derived_layout_comparison":
        subtype = "ROTATION_HYPOTHESIS_UNVERIFIED"
        novel = True
        value = observation["preferred_hypothesis"]
    elif kind == "roi_clock_proposal":
        value = observation["observation"]
        matching = [
            e
            for e in record["evidence"]
            if e["id"] in request.evidence_ids
            and e.get("clock") == value["clock"]
            and e.get("direction") == value["direction"]
        ]
        novel = not matching
        subtype = "NEW_READING_UNVERIFIED" if novel else "CORROBORATED_NO_PROGRESS"
    else:
        raise ValueError("unexpected_candidate_kind")
    proof = dict(
        request_id=request.record()["id"],
        reuse_key=request.reuse_key,
        obligations=request.obligation_ids,
        subtype=subtype,
        novel=novel,
        value_digest=fingerprint(value),
        attempt_id=attempt["receipt"]["id"],
        resolution="UNVERIFIED",
    )
    return dict(id=fingerprint(proof), **proof)


def _reevaluate(record, plan, attempts):
    """Reevaluate remaining frozen obligations from actual attempt results without mutation."""
    lookup = {r.record()["id"]: r for r in plan.requests}
    proposals = []
    novel_keys = set()
    no_progress = 0
    for attempt in attempts:
        receipt = attempt["receipt"]
        request = lookup[receipt["request_id"]]
        support = _support(record, request, attempt)
        if support:
            proposals.append(support)
        if receipt["outcome"] == "failed" or request.strategy == "REUSE_LAYOUT":
            continue
        key = (support["value_digest"], support["reuse_key"]) if support else None
        if support and support["novel"] and key not in novel_keys:
            novel_keys.add(key)
            no_progress = 0
        else:
            no_progress += 1
    unresolved = [
        o["id"]
        for o in record["obligations"]
        if o["status"] in ("OPEN", "CONFLICTING", "INDETERMINATE")
    ]
    result = dict(
        baseline_record_digest=fingerprint(record),
        unresolved_obligations=len(unresolved),
        unresolved_digest=fingerprint(unresolved),
        candidate_support=proposals,
        novel_unverified_candidates=len(novel_keys),
        consecutive_no_progress=no_progress,
        obligations_closed=0,
        admitted_events=0,
        coverage_status="PARTIAL_UNVERIFIED",
    )
    return dict(id=fingerprint(result), **result)


def _ledger(journal, pages, plans, prior=None):
    """Validate page/run state transitions, receipts and immutable reevaluations."""
    if prior is None:
        states = {
            key: dict(
                started=None,
                pending=None,
                attempts=[],
                rounds=0,
                elapsed_ms=0,
                retries=Counter(),
                deferred={},
                terminal=None,
            )
            for key in pages
        }
        totals = Counter(
            attempts=0,
            admitted_roi_cells=0,
            admitted_pixels=0,
            elapsed_ms=0,
            live_roi_cells=0,
            live_pixels=0,
            recovered_cached_live_cells_unknown=0,
        )
        final = None
        processed = 0
    else:
        states, old_totals, final, processed = prior
        totals = Counter(old_totals)
    for event in journal.events[processed:]:
        kind = event["kind"]
        key = event["page_id"]
        rid = event["request_id"]
        payload = event["payload"]
        if final is not None:
            raise ValueError("journal_after_terminal")
        if kind == "RUN_TERMINAL":
            if (
                key is not None
                or rid is not None
                or any(s["terminal"] is None for s in states.values())
            ):
                raise ValueError("premature_run_terminal")
            if (
                payload.get("id") != fingerprint({k: v for k, v in payload.items() if k != "id"})
                or payload.get("run_id") != journal.run_id
                or payload.get("journal_tip") != event["previous"]
                or payload.get("costs") != dict(totals)
                or fingerprint(payload.get("pages"))
                != fingerprint({k: v["terminal"] for k, v in states.items()})
            ):
                raise ValueError("invalid_run_terminal")
            final = payload
            continue
        if key not in states:
            raise ValueError("unknown_journal_page")
        s = states[key]
        p = plans[key]
        requests = {r.record()["id"]: r for r in p.requests}
        if s["terminal"] is not None:
            raise ValueError("page_after_terminal")
        if kind == "PAGE_START":
            if (
                s["started"] is not None
                or rid is not None
                or fingerprint(payload) != fingerprint(p.record())
            ):
                raise ValueError("stale_journal_plan")
            s["started"] = event["id"]
            continue
        if s["started"] is None:
            raise ValueError("page_not_started")
        if kind == "ATTEMPT_RUNNING":
            if s["pending"] or rid not in requests or rid in s["deferred"]:
                raise ValueError("invalid_running_transition")
            done = {
                a["receipt"]["request_id"] for a in s["attempts"] if a["receipt"]["outcome"] in DONE
            }
            if rid in done or set(requests[rid].depends_on) - done:
                raise ValueError("duplicate_or_unready_request")
            if payload["request_id"] != rid or payload["reuse_key"] != requests[rid].reuse_key:
                raise ValueError("invalid_running_identity")
            cells, pixels = payload["reserved_roi_cells"], payload["reserved_pixels"]
            if (cells, pixels) not in ((0, 0), (1, requests[rid].estimated_pixels)) or (
                cells and requests[rid].strategy != "REREAD_ROI"
            ):
                raise ValueError("invalid_reservation")
            s["pending"] = event
            s["rounds"] += 1
            totals.update(attempts=1, admitted_roi_cells=cells, admitted_pixels=pixels)
        elif kind in ("ATTEMPT_RESULT", "ATTEMPT_INTERRUPTED"):
            pending = s["pending"]
            if (
                pending is None
                or pending["request_id"] != rid
                or payload["running_id"] != pending["id"]
            ):
                raise ValueError("orphan_attempt_result")
            if type(payload["wall_ms"]) is not int or payload["wall_ms"] < 0:
                raise ValueError("invalid_elapsed")
            totals["elapsed_ms"] += payload["wall_ms"]
            s["elapsed_ms"] += payload["wall_ms"]
            if kind == "ATTEMPT_RESULT":
                attempt = payload["attempt"]
                if attempt:
                    if attempt["receipt"]["request_id"] != rid:
                        raise ValueError("attempt_result_identity")
                    s["attempts"].append(attempt)
                    _verified_prior(p, s["attempts"], _observed(pages[key].record))
                    rc = attempt["receipt"]
                    if (
                        rc["live_roi_cells"] > pending["payload"]["reserved_roi_cells"]
                        or rc["live_pixels"] > pending["payload"]["reserved_pixels"]
                    ):
                        raise ValueError("reservation_overrun")
                    totals.update(
                        live_roi_cells=rc["live_roi_cells"], live_pixels=rc["live_pixels"]
                    )
                    if payload.get("resumed_cached") and pending["payload"]["reserved_roi_cells"]:
                        if not rc["cached"] or rc["live_roi_cells"]:
                            raise ValueError("invalid_cached_resume")
                        totals["recovered_cached_live_cells_unknown"] += pending["payload"][
                            "reserved_roi_cells"
                        ]
                    if rc["outcome"] == "failed":
                        s["retries"][rid] += 1
                else:
                    s["deferred"][rid] = payload["deferred_reason"]
            else:
                s["retries"][rid] += 1
                if payload["retryable"] is False:
                    s["deferred"][rid] = "interrupted_uncertain"
            reevaluated = _reevaluate(pages[key].record, p, s["attempts"])
            if fingerprint(payload["reevaluation"]) != fingerprint(reevaluated):
                raise ValueError("stale_reevaluation")
            s["pending"] = None
        elif kind == "ATTEMPT_DEFERRED":
            if s["pending"] or rid not in requests or rid in s["deferred"]:
                raise ValueError("invalid_deferred_request")
            s["deferred"][rid] = payload["reason"]
        elif kind == "PAGE_TERMINAL":
            if s["pending"] or rid is not None or payload["state"] not in TERMINAL:
                raise ValueError("invalid_page_terminal")
            if fingerprint(payload["reevaluation"]) != fingerprint(
                _reevaluate(pages[key].record, p, s["attempts"])
            ):
                raise ValueError("stale_page_terminal")
            s["terminal"] = payload
        else:
            raise ValueError("unknown_journal_event")
    return states, dict(totals), final, len(journal.events)


def _page_terminal(journal, key, page, plan, s, reason):
    pending_ids = [
        r.record()["id"]
        for r in plan.requests
        if r.record()["id"]
        not in {
            a["receipt"]["request_id"] for a in s["attempts"] if a["receipt"]["outcome"] in DONE
        }
    ]
    payload = dict(
        state=reason,
        diagnostic_only=True,
        attempts=len(s["attempts"]),
        rounds=s["rounds"],
        pending_requests=pending_ids,
        deferred=s["deferred"],
        plan_disposition=plan.disposition,
        plan_deferred=plan.deferred,
        reevaluation=_reevaluate(page.record, plan, s["attempts"]),
        admitted_events=0,
    )
    journal.append("PAGE_TERMINAL", key, None, payload)
    logger.info(
        "M3 pagina %s | %s | attempt=%s | aperte/incerte=%s",
        key[:12],
        reason,
        payload["attempts"],
        payload["reevaluation"]["unresolved_obligations"],
    )


def _summary(manifest, journal, states, totals, state):
    result = dict(
        schema=SCHEMA,
        policy=POLICY,
        run_id=manifest["id"],
        diagnostic_status=state,
        pages={
            k: s["terminal"]
            or dict(
                state="RUNNING" if s["pending"] else "PAUSED",
                attempts=len(s["attempts"]),
                rounds=s["rounds"],
                deferred=s["deferred"],
            )
            for k, s in states.items()
        },
        costs=totals,
        counts=dict(
            Counter((s["terminal"] or {"state": "PENDING"})["state"] for s in states.values())
        ),
        journal_tip=journal.events[-1]["id"] if journal.events else None,
        admitted_events=0,
    )
    return dict(id=fingerprint(result), **result)


def run_pages(
    pages,
    workdir,
    *,
    run_budget=RunBudget(),
    page_budget=Budget(),
    reader_version=None,
    allow_reread=False,
    reader=None,
    resume=False,
    step_limit=None,
    provenance=None,
    import_checkpoints=(),
):
    """Bounded coordinator. Runtime step_limit pauses without changing the immutable run ID."""
    pages = list(pages)
    if step_limit is not None and (type(step_limit) is not int or step_limit < 0):
        raise ValueError("invalid_step_limit")
    reader_version = reader_version or local_reader_version()
    inputs = dict(provenance or {})
    inputs["cell_checkpoint_digests"] = sorted(file_digest(x) for x in import_checkpoints)
    manifest = manifest_for(pages, run_budget, page_budget, reader_version, allow_reread, inputs)
    key_pages = {p.identity.record()["id"]: p for p in pages}
    plans = {
        k: plan_page(
            p.record,
            p.identity,
            p.layout,
            budget=page_budget,
            limitation=p.limitation,
            reader_version=reader_version,
        )
        for k, p in key_pages.items()
    }
    workdir = Path(workdir)
    root = workdir / "runs" / manifest["id"]
    with run_lease(workdir / "coordinator.lock"):
        manifest_path = root / "manifest.json"
        if manifest_path.exists():
            if not resume:
                raise ValueError("resume_required")
            if fingerprint(json.loads(manifest_path.read_bytes())) != fingerprint(manifest):
                raise ValueError("stale_run_manifest")
        else:
            if resume:
                raise ValueError("no_exact_run_to_resume")
            _publish(manifest_path, manifest)
        journal = Journal(root / "journal", manifest["id"])
        logger.info(
            "M3 shadow | run=%s | pagine=%s | resume=%s | journal=%s",
            manifest["id"][:12],
            len(pages),
            resume,
            len(journal.events),
        )
        cache = AttemptCache(workdir / "cache")
        ledger = _ledger(journal, key_pages, plans)
        states, totals, final, _ = ledger
        if final is not None:
            output = root / "final.json"
            if output.exists():
                if fingerprint(json.loads(output.read_bytes())) != fingerprint(final):
                    raise ValueError("final_artifact_mismatch")
            else:
                _publish(output, final)
            return final
        # Historical imports are exact, verified, and occur under the same cache writer lease.
        if import_checkpoints:
            if (
                sorted(file_digest(path) for path in import_checkpoints)
                != inputs["cell_checkpoint_digests"]
            ):
                raise ValueError("historical_checkpoint_changed")
            from core.punch_coverage.recovery_replay import import_cell_checkpoint

            for k, plan in plans.items():
                for request in plan.requests:
                    if request.strategy == "REREAD_ROI":
                        for path in import_checkpoints:
                            import_cell_checkpoint(request, key_pages[k].layout, path, cache)
        executed_steps = 0
        while True:
            ledger = _ledger(journal, key_pages, plans, ledger)
            states, totals, _, _ = ledger
            active = next((k for k, s in states.items() if s["terminal"] is None), None)
            if active is None:
                final = _summary(manifest, journal, states, totals, "DIAGNOSTIC_FINISHED")
                journal.append("RUN_TERMINAL", None, None, final)
                _publish(root / "final.json", final)
                return final
            if step_limit is not None and executed_steps >= step_limit:
                return _summary(manifest, journal, states, totals, "PAUSED")
            key = active
            p = key_pages[key]
            plan = plans[key]
            s = states[key]
            if s["started"] is None:
                journal.append("PAGE_START", key, None, plan.record())
                continue
            if not plan.requests:
                reason = plan.disposition if plan.disposition in TERMINAL else "STOP_BUDGET"
                _page_terminal(journal, key, p, plan, s, reason)
                continue
            lookup = {r.record()["id"]: r for r in plan.requests}
            done = {
                a["receipt"]["request_id"] for a in s["attempts"] if a["receipt"]["outcome"] in DONE
            }
            pending = s["pending"]
            if pending:
                # A crash after a raw cache publication can resume without repeating work.
                rid = pending["request_id"]
                request = lookup[rid]
                try:
                    raw = cache.get(request.reuse_key)
                except ValueError:
                    journal.append(
                        "ATTEMPT_INTERRUPTED",
                        key,
                        rid,
                        dict(
                            running_id=pending["id"],
                            wall_ms=0,
                            retryable=False,
                            elapsed_unknown=True,
                            reevaluation=_reevaluate(p.record, plan, s["attempts"]),
                        ),
                    )
                    ledger = _ledger(journal, key_pages, plans, ledger)
                    states, _, _, _ = ledger
                    _page_terminal(journal, key, p, plan, states[key], "HOLD_FAILED")
                    continue
                if raw is None:
                    # An interrupted live ROI may already have incurred cost; never retry it blindly.
                    retryable = (
                        request.strategy != "REREAD_ROI"
                        and s["retries"][rid] < run_budget.retry_geometry_failures
                    )
                    journal.append(
                        "ATTEMPT_INTERRUPTED",
                        key,
                        rid,
                        dict(
                            running_id=pending["id"],
                            wall_ms=0,
                            retryable=retryable,
                            elapsed_unknown=True,
                            reevaluation=_reevaluate(p.record, plan, s["attempts"]),
                        ),
                    )
                    if not retryable:
                        ledger = _ledger(journal, key_pages, plans, ledger)
                        states, _, _, _ = ledger
                        _page_terminal(
                            journal, key, p, plan, states[key], "HOLD_UNCERTAIN_INTERRUPTED"
                        )
                    continue
                resume_cached = True
            else:
                resume_cached = False
                # A cap stops this page/job without downgrading an unresolved obligation.
                page_elapsed = s["elapsed_ms"]
                if (
                    totals["attempts"] >= run_budget.max_attempts
                    or totals["elapsed_ms"] >= run_budget.max_elapsed_ms
                    or s["rounds"] >= run_budget.max_rounds_per_page
                    or s["rounds"] >= plan.budget.max_attempts
                    or page_elapsed >= plan.budget.max_elapsed_ms
                ):
                    _page_terminal(journal, key, p, plan, s, "STOP_BUDGET")
                    continue
                evaluation = _reevaluate(p.record, plan, s["attempts"])
                if (
                    run_budget.max_no_progress > 0
                    and evaluation["consecutive_no_progress"] >= run_budget.max_no_progress
                ):
                    _page_terminal(journal, key, p, plan, s, "STOP_NO_PROGRESS")
                    continue
                request = next(
                    (
                        r
                        for r in plan.requests
                        if r.record()["id"] not in done
                        and r.record()["id"] not in s["deferred"]
                        and set(r.depends_on) <= done
                    ),
                    None,
                )
                if request is None:
                    failed = any(
                        a["receipt"]["outcome"] == "failed"
                        and a["receipt"]["request_id"] not in done
                        for a in s["attempts"]
                    )
                    reason = (
                        "HOLD_FAILED"
                        if failed
                        else "HOLD_EVIDENCE"
                        if evaluation["candidate_support"]
                        else "HOLD_REVIEW"
                    )
                    _page_terminal(journal, key, p, plan, s, reason)
                    continue
                rid = request.record()["id"]
                if s["retries"][rid] > run_budget.retry_geometry_failures or (
                    request.strategy == "REREAD_ROI" and s["retries"][rid]
                ):
                    journal.append("ATTEMPT_DEFERRED", key, rid, dict(reason="retry_cap"))
                    continue
                try:
                    cached = cache.get(request.reuse_key) is not None
                except ValueError:
                    journal.append("ATTEMPT_DEFERRED", key, rid, dict(reason="corrupt_cache"))
                    ledger = _ledger(journal, key_pages, plans, ledger)
                    states, _, _, _ = ledger
                    _page_terminal(journal, key, p, plan, states[key], "HOLD_FAILED")
                    continue
                cells = pixels = 0
                if request.strategy == "REREAD_ROI" and not cached:
                    if not allow_reread:
                        journal.append(
                            "ATTEMPT_DEFERRED", key, rid, dict(reason="live_reread_disabled")
                        )
                        continue
                    cells = 1
                    pixels = request.estimated_pixels
                    if (
                        totals["admitted_roi_cells"] + cells > run_budget.max_live_roi_cells
                        or totals["admitted_pixels"] + pixels > run_budget.max_live_pixels
                    ):
                        journal.append("ATTEMPT_DEFERRED", key, rid, dict(reason="global_roi_cap"))
                        continue
                pending = journal.append(
                    "ATTEMPT_RUNNING",
                    key,
                    rid,
                    dict(
                        request_id=rid,
                        reuse_key=request.reuse_key,
                        reserved_roi_cells=cells,
                        reserved_pixels=pixels,
                        cached_before=cached,
                    ),
                )
            stamp = monotonic()
            execution = execute_plan(
                plan,
                p.record,
                p.layout,
                p.source,
                cache=cache,
                allow_reread=allow_reread and not resume_cached,
                reader=reader,
                selected_request_ids=(rid,),
                prior_attempts=s["attempts"],
            )
            if len(execution["attempts"]) > 1:
                raise ValueError("multiple_attempt_results")
            attempt = execution["attempts"][0] if execution["attempts"] else None
            reason = execution["deferred"][0]["reason"] if execution["deferred"] else None
            if attempt is None and not reason:
                raise ValueError("missing_attempt_result")
            reevaluated = _reevaluate(
                p.record, plan, [*s["attempts"], attempt] if attempt else s["attempts"]
            )
            journal.append(
                "ATTEMPT_RESULT",
                key,
                rid,
                dict(
                    running_id=pending["id"],
                    attempt=attempt,
                    deferred_reason=reason,
                    wall_ms=round((monotonic() - stamp) * 1000),
                    resumed_cached=resume_cached,
                    reevaluation=reevaluated,
                ),
            )
            executed_steps += 1
            logger.info(
                "M3 pagina %s | %s | %s | nuove ROI=%s",
                key[:12],
                request.strategy,
                attempt["receipt"]["outcome"] if attempt else reason,
                attempt["receipt"]["live_roi_cells"] if attempt else 0,
            )
