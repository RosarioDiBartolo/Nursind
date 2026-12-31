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
