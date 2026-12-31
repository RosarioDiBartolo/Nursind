"""Reconcile a frozen physical cohort with a read-only Workspace snapshot."""
from collections import Counter, defaultdict
from contextlib import ExitStack
import json
import zlib

from core.pipeline.completion import track_progress
from core.workspace import saved_coverage_io as io
from core.workspace.saved_coverage import adjacent_issues, reconcile_rows, verify_regions


def assess(key, base, aliases, inventories, workspace, a2, analysis, result, occurrences):
    if len(aliases) != int(base["aliases"]) or not aliases:
        return "alias_changed"
    if all(r["independent_coverage_confirmed"] or r["page_state_reason"] == "AI_reviewed_success"
           for _, r in aliases):
        return "canonical_confirmation"
    if any(r["page_state"] != base["state"] or r["events"] != int(base["events"])
           for _, r in aliases):
        return "projection_changed"
    if base["result"] == "actual_gap":
        return "archived_discrepancy"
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
    check = io.checkpoint(a2, key)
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
        saved = io.searches(analysis[block], ref)
        page = json.loads(zlib.decompress(raw))["page"]
        reason = reconcile_rows(saved, check[-1], page, ready)
        if reason:
            return reason
        evidence = "bound_rows"
    person = row.get("employee_id")
    group = (ref[0], person or key)
    occurrences[group].extend((ts, d, key) for ts, d in ready.values())
    result["pair_scope"] = "lot_employee" if person else "page"
    return evidence


def run(runs, scope, archive):
    pages, inventories = io.inventories(scope, archive)
    diagnostics = runs / "diagnostics"
    output = []
    occurrences = defaultdict(list)
    with ExitStack() as stack:
        a2 = io.readonly(stack, diagnostics / "deterministic-recovery-plan-20261229" /
                         "OP-E2-W/A2-night/checkpoint.sqlite")
        analysis = {block: io.readonly(stack, diagnostics / "analyze-documents" / block / "analysis.sqlite")
                    for block in ("blocco-1", "blocco-2-input")}
        workspace = io.readonly(stack, runs / ".workspace.sqlite")
        revision = workspace.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]
        refs = io.projection(workspace, pages)
        for key, base in track_progress(pages.items(), total=len(pages), stage="Reconcile saved coverage"):
            item = dict(key=key, lot=base["lot"], baseline=base["state"], events=base["events"],
                        calendar=base["calendar"], previous=base["reason"], zones="", negatives="",
                        anchors="", pair_scope="", eu="", explorer=base["Explorer"])
            item["reason"] = assess(key, base, refs[key], inventories, workspace, a2, analysis, item, occurrences)
            output.append(item)
    issues = Counter()
    for group in track_progress(occurrences.values(), total=len(occurrences), stage="E/U within 12 hours"):
        issues.update(adjacent_issues(group))
    for item in output:
        if item["pair_scope"]:
            item["eu"] = issues[item["key"]]
    return revision, output
