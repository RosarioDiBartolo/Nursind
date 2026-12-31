"""Reconcile a frozen physical cohort with a read-only Workspace snapshot."""
from collections import Counter, defaultdict
from contextlib import ExitStack
from functools import cache
import json
import logging
import zlib

from core.pipeline.completion import track_progress
from core.workspace import saved_coverage_io as io
from core.workspace.saved_coverage import pairing_issues, reconcile_rows, verify_regions

logger = logging.getLogger(__name__)


def assess(key, base, aliases, inventories, workspace, evidence, result):
    if len(aliases) != int(base["aliases"]) or not aliases:
        return "alias_changed"
    if any(r["page_state"] != base["state"] or r["events"] != int(base["events"])
           for _, r in aliases):
        return "projection_changed"
    if base["result"] == "actual_gap":
        return "archived_discrepancy"
    if io.confirmed(aliases):
        return "canonical_confirmation"
    if any(r["manual_reviewed"] for _, r in aliases):
        return "manual_protected"
    if any(r["residual_gaps"] for _, r in aliases):
        return "open_residual"
    if base["calendar"] not in ("full", "split"):
        return "calendar_" + base["calendar"]
    if len(aliases) != 1:
        return "alias_review"
    ref, row = aliases[0]
    r, z, j = (index.get(ref) for index in inventories)
    if not all(x and x["key"] == key for x in (r, z, j)):
        return "missing_inventory"
    fingerprint, raw = io.detail(workspace, ref)
    if not fingerprint or not (fingerprint == r["sha_detail"] == z["detail"] == j["detail"]):
        return "detail_changed"
    if not (r["frame_now"] == z["frame"] == j["frame"] and r["binding"] == z["binding"] == "OK"):
        return "frame_or_binding"
    if r["period"] != base["month"] or r["open"] != "{}" or r["holds"] != "[]":
        return "calendar_or_hold"
    if base["calendar"] == "full" and r["days"] != r["expected"]:
        return "days"
    if j["reason"] == "V4_RESOLVED":
        return "archived_V4"
    if any(z[k] != "0" for k in ("negative_unbound", "word_total", "token_ambiguous",
                                 "unknown_clock_context", "unknown_identity_words", "nonclock_unproved")):
        return "unresolved_inventory"
    if z["verified_search"] != "1" or z["union"] != z["negative_bound"]:
        return "open_zones"
    a2 = evidence("deterministic-recovery-plan-20261229/OP-E2-W/A2-night/checkpoint.sqlite")
    check = io.checkpoint(a2, key) if a2 is not None else None
    if not check:
        return "missing_checkpoint"
    reason, negatives = verify_regions(check, key, j["frame"], base["month"])
    if reason:
        return reason
    zones = len(check[-1]["regions"])
    result.update(zones=zones, negatives=negatives, anchors=zones-negatives)
    if not (str(zones) == r["denominator"] == r["search_ids"]
            and str(negatives) == r["negative_bound"] == z["negative_bound"]):
        return "balance"
    ready = io.events(workspace, ref)
    if len(ready) != row["events"] or any(not t or d not in ("E", "U") for t, d in ready.values()):
        return "event_identity"
    if (j["with_old_detector"] == "COMPLETA_CONDIZIONALE" and z["proposed"] == "READY"
            and str(len(ready)) == r["anchor_bound"] == j["events"] and zones-negatives == len(ready)):
        evidence = "bound_A2_E2" if str(negatives) == z["negative_both_exact"] else "bound_A2"
    else:
        if not r["blocks"].startswith("ANCHOR") or "A2_RESIDUAL" in r["blocks"]:
            return "other_residual"
        block = ref[0].split("/")[0].lower().replace(" ", "-")
        if block not in ("blocco-1", "blocco-2-input"):
            return "missing_searches"
        analysis = evidence(f"analyze-documents/{block}/analysis.sqlite")
        if analysis is None:
            return "missing_searches"
        saved = io.searches(analysis, ref)
        page = json.loads(zlib.decompress(raw))["page"]
        reason = reconcile_rows(saved, check[-1], page, ready)
        if reason:
            return reason
        evidence = "bound_rows"
    return evidence


def update_pairing(db, refs, output):
    """Read Effective histories in the same snapshot. Emit only pending page results."""
    targets = defaultdict(lambda: defaultdict(dict))
    for item in output:
        item.update(pair_scope="", eu="")
        if not item["reason"].startswith("bound_"):
            continue
        ((lot, ref), row), = refs[item["key"]]
        person = row.get("employee_id")
        if not person:
            item["pair_scope"] = "unknown_employee"
            continue
        targets[lot][str(person)][ref] = item

    identities = """
        SELECT CAST(json_extract(payload,'$.employee_id') AS TEXT), ref
        FROM explorer_projection WHERE lot=? AND stage='effective'
    """
    events = """
        SELECT ref, payload FROM ready_projection
        WHERE lot=? AND ref IN (SELECT value FROM json_each(?))
    """
    for lot, people in track_progress(targets.items(), total=len(targets), stage="E/U histories by lot"):
        documents = defaultdict(list)
        for person, ref in db.execute(identities, (lot,)):
            if person in people:
                documents[person].append(ref)
        for person, pages in track_progress(people.items(), total=len(people), stage="E/U 16h by employee"):
            history = [dict(json.loads(raw), _coverage_ref=ref)
                       for ref, raw in db.execute(events, (lot, json.dumps(documents[person])))]
            counts = Counter(event["_coverage_ref"] for event in history)
            if any(counts[ref] != int(item["events"]) for ref, item in pages.items()):
                raise ValueError("inconsistent Effective pairing history")
            issues = pairing_issues(history)
            for ref, item in pages.items():
                if issues is None:
                    item["pair_scope"] = "invalid_history"
                else:
                    item.update(pair_scope="lot_employee_16h", eu=issues[ref])
    skipped = sum(item["pair_scope"] in {"unknown_employee", "invalid_history"} for item in output)
    if skipped:
        logger.warning("E/U unavailable for %d pages: missing employee or invalid history", skipped)


def run(runs, scope, archive):
    pages, inventories = io.inventories(scope, archive)
    diagnostics = runs / "diagnostics"
    output = []
    with ExitStack() as stack:
        @cache
        def evidence(relative):
            path = diagnostics / relative
            return io.readonly(stack, path) if path.is_file() else None

        workspace = io.readonly(stack, runs / ".workspace.sqlite")
        revision = workspace.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]
        refs = io.projection(workspace, pages)
        for key, base in track_progress(pages.items(), total=len(pages), stage="Reconcile saved coverage"):
            item = dict(key=key, lot=base["lot"], baseline=base["state"], events=base["events"],
                        calendar=base["calendar"], previous=base["reason"], zones="", negatives="",
                        anchors="", pair_scope="", eu="", explorer=base["Explorer"])
            item["reason"] = assess(key, base, refs[key], inventories, workspace, evidence, item)
            output.append(item)
        update_pairing(workspace, refs, output)
    return revision, output


def _score_native(page, events, observed):
    from core.workspace.saved_coverage import document_stamps, native_proposals

    proposal = native_proposals(page, events)
    # The independent reading only scores an already finished prediction.
    truth = Counter((o["date"], o["direction"], o["time"]) for o in observed)
    before = Counter(document_stamps(events))
    after = before.copy()
    for change in proposal["changes"]:
        if change["before"]:
            after[change["before"]] -= 1
        after[change["after"]] += 1
    return dict(proposal, before_exact=before == truth, after_exact=after == truth,
                before_events=before.total(), after_events=after.total(),
                missing=(truth - after).total(), extra=(after - truth).total())


def _masked_sets(stamps):
    """Single punches and distinct multi-punch omissions. One physical mask per page."""
    from datetime import date

    calendar, directions = defaultdict(set), defaultdict(set)
    for index, (day, sign, _) in enumerate(stamps):
        calendar[date.fromisoformat(day)].add(index)
        directions[sign].add(index)
        yield "single", {index}
    days = sorted(calendar)
    groups = [("page", set(range(len(stamps))))]
    groups.extend(("direction", v) for v in directions.values())
    groups.extend(("day", calendar[d]) for d in days)
    groups.extend(("two_days", calendar[a] | calendar[b]) for a, b in zip(days, days[1:]) if (b - a).days == 1)
    seen = set()
    for name, mask in groups:
        key = frozenset(mask)
        if len(mask) > 1 and key not in seen:
            seen.add(key)
            yield name, key


def _masked_replay(page, events, stamps, mask, *, ocr=False):
    """Score deleted occurrences. Native reconstructions also require original word positions."""
    from core.workspace.saved_coverage import native_proposals

    remaining = [e for i, e in enumerate(events) if i not in mask]
    if ocr:
        from core.workspace.coverage_positive_rule_probe import ocr_proposals
        prediction = ocr_proposals(page, remaining)
        proposed = Counter(c["after"] for c in prediction["changes"])
        expected = Counter(stamps[i] for i in mask)
        if proposed - expected:
            return "wrong"
        if proposed == expected:
            return "exact"
        return "partial" if proposed else "held"
    prediction = native_proposals(page, remaining)
    changes = prediction["changes"]
    if prediction["status"] == "hold" and not changes:
        return "held"
    removed = {stamps[i]: events[i]["anchor"]["word_indices"] for i in mask}
    if (len(removed) != len(mask) or Counter(c["after"] for c in changes) != Counter(removed.keys())
            or any(c["action"] != "add" or not set(c["words"]).intersection(removed[c["after"]])
                   or c["after"][2] in {"00:00", "24:00"} and c.get("documentary_only") is not True
                   for c in changes)):
        return "wrong"
    return "exact"


def _stress(cases, progress, *, ocr=False):
    from core.workspace.saved_coverage import document_stamps

    stats = defaultdict(Counter)
    samples = [(item, page, events, list(document_stamps(events))) for item, page, events in cases]
    size = sum(1 for *_, stamps in samples for _ in _masked_sets(stamps))
    if size:
        mode = "Saved OCR" if ocr else "Native"
        progress.phase(f"{mode} recovery | single and multiple omissions, unchanged text", total=size)
    for item, page, events, stamps in samples:
        local = defaultdict(Counter)
        for scenario, mask in _masked_sets(stamps):
            status = _masked_replay(page, events, stamps, mask, ocr=ocr)
            local[scenario][status] += 1
            if not ocr and scenario == "single":
                _, _, clock = stamps[next(iter(mask))]
                if clock in {"00:00", "24:00"}:
                    local[clock][status] += 1
            progress.advance()
        item["omissions"] = dict(local)
        for key, counts in local.items():
            stats[key].update(counts)
    return dict(stats)


def _recovery_score(page, events, observations, is_ocr):
    from core.workspace.saved_coverage import document_stamps

    if not is_ocr:
        if events:
            return _score_native(page, events, observations)
        from core.workspace.coverage_assessment_shadow import native_empty
        empty = native_empty(page, events)
        return dict(empty, changes=[], before_exact=not observations, after_exact=not observations,
                    before_events=0, after_events=0)
    from core.workspace.coverage_positive_rule_probe import ocr_proposals

    result = ocr_proposals(page, events)
    # OCR token agreement only concerns readable cells. Score against the full reading last.
    if result["status"] == "text_match":
        result["status"] = "local_match"
    truth = Counter((o["date"], o["direction"], o["time"]) for o in observations)
    original = Counter(document_stamps(events))
    missing, extra = truth - original, original - truth
    offered = Counter(c["after"] for c in result["changes"])
    if any(c["action"] != "add" or c["before"] for c in result["changes"]):
        raise ValueError("unexpected OCR edit")
    return dict(result, before_exact=original == truth, after_exact=original + offered == truth,
                before_events=original.total(), after_events=original.total() + offered.total(),
                correct=(offered & missing).total(), incorrect=(offered - missing).total(),
                missing=(missing - offered).total(), extra=extra.total())


def _recovery_summary(results, stress, ocr_stress):
    native = Counter(r["status"] for r in results if r["format"] == "nativo")
    ocr = [r for r in results if r["format"] == "OCR"]
    wrong = sum(r.get("incorrect", 0) for r in ocr)
    wrong += sum(r.get("after_exact") is False and r["status"] in {"text_match", "proposal", "empty_supported"}
                 for r in results if r["format"] == "nativo")
    def multi(stats):
        return sum((c for k, c in stats.items() if k not in {"00:00", "24:00", "single"}), Counter())

    multiple, ocr_multi = multi(stress), multi(ocr_stress)
    single = stress.get("single", Counter())
    ocr_single = ocr_stress.get("single", Counter())
    midnight = stress.get("00:00", Counter()) + stress.get("24:00", Counter())
    return dict(pages=len(results), native_matches=native["text_match"], empty=native["empty_supported"],
                native_proposals=native["proposal"], native_holds=native["hold"],
                ocr_scored=sum("before_exact" in r for r in ocr), ocr_partial=sum(r["status"] == "partial_reading" for r in ocr),
                ocr_additions=sum(len(r["changes"]) for r in ocr), ocr_review=sum(len(r.get("review", [])) for r in ocr),
                ocr_unresolved=sum(r.get("after_exact") is False for r in ocr),
                midnight=f"{midnight['exact']}/{midnight.total()}", single=f"{single['exact']}/{single.total()}",
                multiple=f"{multiple['exact']}/{multiple.total()}",
                ocr_single=f"{ocr_single['exact']}/{ocr_single.total()}",
                ocr_multiple=f"{ocr_multi['exact']}/{ocr_multi.total()}", ocr_in_part=ocr_multi["partial"],
                invalid=sum(r["status"] == "invalid" for r in results),
                errors=wrong + multiple["wrong"] + single["wrong"] + ocr_single["wrong"] + ocr_multi["wrong"])


def simulate_native(runs, seed, expected, *, ocr=0):
    """Bounded development replay. No production decision and no new receipts."""
    from core.pipeline.progress import progress_operation

    with progress_operation("Saved coverage | load review scope", total=expected + ocr) as progress, ExitStack() as stack:
        path = io.accepted_directory(runs).parent / "REVISIONI.csv"
        scope = io.native_scope(path, seed, expected, **({"ocr": ocr} if ocr else {}))
        progress.set_activity("opening read-only Workspace snapshot")
        db = io.readonly(stack, runs / ".workspace.sqlite")
        revision = int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0])
        base = int(scope[0]["revisione_iniziale"])
        progress.phase(f"Saved coverage | reconstruct r{base} and score | snapshot r{revision}", total=len(scope))
        results, cases, ocr_cases = [], [], []
        for item in scope:
            is_ocr = item.get("tipo") == "OCR"
            try:
                if is_ocr and item["lettura"] == "parziale":
                    result = dict(status="partial_reading", changes=[])
                else:
                    case = io.native_case(db, item)
                    result = _recovery_score(*case, is_ocr) if ocr else _score_native(*case)
            except (KeyError, TypeError, ValueError, IndexError, OverflowError) as exc:
                result = dict(status="invalid", reason="unverified_input", changes=[])
                logger.debug("Coverage input %s rejected (%s)", item["id"], type(exc).__name__)
            results.append(dict(id=item["id"], group=item["copertura_prima"], format=item.get("tipo", "nativo"), **result))
            if ocr and result.get("before_exact") and result["before_events"]:
                if is_ocr:
                    ocr_cases.append((results[-1], case[0], case[1]))
                elif result["status"] == "text_match":
                    cases.append((results[-1], case[0], case[1]))
            progress.advance()
        if ocr:
            stress = _stress(cases, progress)
            ocr_stress = _stress(ocr_cases, progress, ocr=True)
            summary = _recovery_summary(results, stress, ocr_stress)
            status = "partial" if summary["errors"] or summary["invalid"] else "success"
            progress.finish(status=status, details=" ".join(f"{k}={v}" for k, v in summary.items()) + " output=stdout")
            return dict(status=status, baseline=base, revision=revision, summary=summary, items=results,
                        omissions=stress, ocr_omissions=ocr_stress)
        counts = Counter(r["status"] for r in results)
        proposals = Counter(c["action"] for r in results for c in r["changes"])
        errors = sum(r.get("after_exact") is False and r["status"] in {"text_match", "proposal"} for r in results)
        summary = dict(pages=expected, matched=counts["text_match"], proposed=counts["proposal"],
                       additions=proposals["add"], dates=proposals["date"], held=counts["hold"],
                       invalid=counts["invalid"], errors=errors)
        status = "partial" if errors or counts["invalid"] else "success"
        progress.finish(status=status, details=" ".join(f"{k}={v}" for k, v in summary.items()) + " output=stdout")
    return dict(status=status, baseline=base, revision=revision, summary=summary, items=results)
