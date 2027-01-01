"""Read current Effective metadata, keeping historical evidence explicitly separate."""
from collections import Counter, defaultdict
from contextlib import ExitStack
import json
import re

from core.pipeline.progress import progress_operation
from core.workspace import saved_coverage_io as io
from core.workspace.canonical_page_state import stored_page_state
from core.workspace.saved_coverage_delta import approved_keys, comparison_keys, verify_comparison_aliases
from core.workspace.saved_coverage_receipts import archived_review, review_receipts


_KEY = re.compile(r"[0-9a-f]{64}-[1-9][0-9]*")
_FIELDS = """source_sha256 page employee_id events residual_gaps review_status
page_state_policy page_state_stage page_state page_state_reason coverage_basis
coverage_reason independent_coverage_confirmed diagnostic_only operational_queue_eligible
ai_review_receipt_sha published_delivery review_history_present geometry_gap_ids review_evidence""".split()
_PATHS = ",".join("'$." + field + "'" for field in _FIELDS)
_FROM = "FROM explorer_projection WHERE stage='effective' AND lot NOT GLOB ':parse:*'"


def _index(path, total=None):
    rows = {}
    with progress_operation("Coverage | read " + path.name, total=total) as progress:
        for item in io.records(path):
            key = item["key"]
            if not _KEY.fullmatch(key) or key in rows:
                raise ValueError("invalid or duplicate physical key")
            rows[key] = item
            progress.advance()
        if not rows or (total is not None and len(rows) != total):
            raise ValueError("incomplete coverage index")
    return rows


def _matches(lot, row, filters):
    parts = lot.split("/")
    return (filters.get("block") in (None, parts[0])
            and filters.get("lot") in (None, lot, *parts[1:2])
            and filters.get("employee") in (None, str(row["employee_id"]))
            and filters.get("sha256") in (None, row["source_sha256"])
            and filters.get("page") in (None, row["page"]))


def _reference(lot, row):
    state = stored_page_state(row, "effective")
    if type(row["events"]) is not int or row["events"] < 0:
        raise ValueError("invalid Effective event count")
    return dict(lot=lot, employee_id=row["employee_id"], state=state,
                state_reason=row["page_state_reason"], events=row["events"],
                review_status=row["review_status"], coverage_reason=row["coverage_reason"],
                independent=(row["independent_coverage_confirmed"] is True
                             and row["coverage_basis"] == "independent_whole_page"),
                residual_gaps=Counter(gap["reason"] for gap in row["residual_gaps"]),
                geometry_gaps=len(row["geometry_gap_ids"] or []))


def _snapshot(db, filters, approved, compared, revision, expected=None):
    pages = defaultdict(list)
    aliases = defaultdict(set)
    receipts = review_receipts(db, revision)
    invalid = 0
    with progress_operation("Coverage | Effective projection") as progress:
        total, = db.execute("SELECT COUNT(*) " + _FROM).fetchone()
        progress.phase("Coverage | Effective metadata", total=total)
        for lot, ref_id, payload in db.execute(f"SELECT lot,ref,json_extract(payload,{_PATHS}) " + _FROM):
            progress.advance()
            row = dict(zip(_FIELDS, json.loads(payload), strict=True))
            selected = _matches(lot, row, filters)
            key = f"{row['source_sha256']}-{row['page']}"
            if not _KEY.fullmatch(key) or type(row["page"]) is not int:
                invalid += int(selected)
                continue
            if expected is not None:
                expected[key].add((lot, ref_id))
            if key in approved or key in compared:
                aliases[key].add((lot, ref_id))
            try:
                ref = _reference(lot, row)
                ref["archived_review"] = archived_review(db, lot, ref_id, row)
                if (key, lot, ref_id) in receipts:
                    ref["review_receipt"] = True
            except (TypeError, ValueError, KeyError):
                ref = dict(lot=lot, employee_id=row["employee_id"], state="invalid", events=None,
                           review_status=None, independent=False, coverage_reason="invalid_projection",
                           residual_gaps={}, geometry_gaps=0)
            pages[key].append(dict(ref, selected=selected))
        if any(aliases.get(key) != expected for key, expected in approved.items()):
            raise ValueError("whole-page aliases no longer match Effective")
        verify_comparison_aliases(compared, aliases, revision)
        pages = {key: refs for key, refs in pages.items() if any(r["selected"] for r in refs)}
        invalid += sum(r["state"] == "invalid" for refs in pages.values() for r in refs)
        if invalid:
            progress.finish(status="partial", details=f"invalid references={invalid}")
    return pages, invalid


def _assess(refs, archive, cumulative, count, whole_page):
    # A successful full AI reading remains evidence even with operational gaps.
    if any(r["review_status"] == "ok" for r in refs):
        return "confirmed", "ai_review_success"
    if any(r["independent"] for r in refs):
        return "confirmed", "independent_whole_page"
    saved = {r.get("archived_review") for r in refs} - {None}
    if "ai_archive_success" in saved:
        return "confirmed", "ai_archive_success"
    if whole_page:
        return "confirmed", whole_page
    if any(r.get("review_receipt") for r in refs):
        return "confirmed", "ai_review_receipt"
    if any(r["coverage_reason"] == "printed_repetition_shortfall" for r in refs):
        return "incomplete", "printed_repetition_shortfall"
    if any(r["state"] == "invalid" for r in refs):
        return "undetermined", "invalid_projection"
    if count is None:
        return "undetermined", "alias_event_counts_differ"
    if archive and archive["reason"].startswith("bound_"):
        if len(refs) != 1 or archive["lot"] != refs[0]["lot"]:
            return "undetermined", "archive_alias_changed"
        if not archive.get("current_events"):
            return "undetermined", "archive_count_unavailable"
        if str(count) != archive["current_events"]:
            return "undetermined", "archive_count_changed"
        return "conditional", "archive_count_only"
    if cumulative is not None:
        if cumulative == count:
            return "conditional", "cumulative_count_only"
        return "undetermined", "cumulative_count_changed"
    if saved:
        return "undetermined", min(saved)
    if any(r["review_status"] == "partial" for r in refs):
        return "undetermined", "partial_review"
    if archive:
        return "undetermined", "historical_" + archive["reason"]
    return "undetermined", refs[0]["coverage_reason"] or "no_current_evidence"


def _alias_candidates(pages, expected, history, prior, approved, compared):
    for key, refs in pages.items():
        if len(refs) < 2 or key in history or key in approved or key in compared:
            continue
        count = prior.get(key)
        if not count or any(r["events"] != count for r in refs):
            continue
        if _assess(refs, None, count, count, None) == ("conditional", "cumulative_count_only"):
            yield key, dict(events=count, state="READY", references=refs, expected=expected[key])


def _reviewed_pdfs(accepted):
    reviewed = set()
    for row in io.records(accepted.parent / "REVISIONI.csv"):
        key = row["chiave"]
        if not _KEY.fullmatch(key):
            raise ValueError("Invalid reviewed page key")
        reviewed.add(key[:64])
    if not reviewed:
        raise ValueError("Missing review exclusions")
    return reviewed


def _native_candidates(pages, history, prior, approved, compared, *, native_bound=False, native_month=False):
    for key, refs in pages.items():
        if len(refs) != 1 or key in approved or key in compared:
            continue
        ref, = refs
        count = ref["events"]
        # A technical failure invalidates the extraction. An operational
        # classification (including EXCLUDED) says nothing about the evidence.
        if ref["state"] in {"BLOCKED", "invalid"} or not count or ref["review_status"] == "partial":
            continue
        archive = history.get(key)
        if archive and not native_bound:
            continue
        assessed = _assess(refs, archive, prior.get(key), count, None)
        if archive and archive["reason"] not in {"bound_rows", "bound_A2", "bound_A2_E2"}:
            if (native_month and archive["reason"] in {"open_zones", "unresolved_inventory"}
                    and assessed == ("undetermined", "historical_" + archive["reason"])
                    and archive["lot"] == ref["lot"] and archive.get("current_events") == str(count)
                    and not ref["geometry_gaps"] and not ref["residual_gaps"]):
                yield key, dict(events=count, state=ref["state"], references=refs, native_bound=True,
                                archived=True, whole_month=True)
            continue
        basis = "archive_count_only" if archive else "cumulative_count_only"
        if assessed == ("conditional", basis):
            yield key, dict(events=count, state=ref["state"], references=refs,
                            native_bound=native_bound, archived=bool(archive))


def current(runs, accepted, summary, *, cumulative=None, details=False, deltas=(), comparisons=(),
            native_text=False, native_bound=False, native_month=False, native_aliases=False, **filters):
    """Filters select physical keys. Keep other aliases visible, especially disagreements."""
    if native_month and not native_bound:
        raise ValueError("Month evidence requires --native-bound")
    if native_bound and not native_text:
        raise ValueError("Bound archive evidence requires --native-text")
    if native_text or native_aliases:
        from core.workspace.saved_coverage_summary import verified_inputs

        if not cumulative:
            raise ValueError("Native confirmation requires a sealed index")
        seals = verified_inputs(accepted, cumulative, native_aliases=native_aliases)
    history = _index(accepted / "pages.csv", summary["pages"])
    if Counter(r["reason"] for r in history.values()) != summary["reasons"]:
        raise ValueError("archive summary mismatch")
    prior = {key: int(row["eventi"]) for key, row in _index(cumulative).items()} if cumulative else {}
    if any(n < 0 for n in prior.values()):
        raise ValueError("invalid cumulative count")
    approved = approved_keys(deltas)
    compared = comparison_keys(comparisons)
    matches = set()
    with ExitStack() as stack:
        db = io.readonly(stack, runs / ".workspace.sqlite")
        revision, = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
        expected = defaultdict(set) if native_aliases else None
        pages, invalid = _snapshot(db, filters, approved, compared, int(revision), expected)
        if (native_text or native_aliases) and invalid:
            raise ValueError("Native confirmation requires valid references")
        reviewed = _reviewed_pdfs(accepted) if native_aliases else set()
        if native_text:
            from core.workspace.saved_coverage_audit import confirmed_native_text

            candidates = dict(_native_candidates(pages, history, prior, approved, compared,
                                                 native_bound=native_bound, native_month=native_month))
            if native_bound and native_aliases:
                # The label fallback needs the sealed review exclusions and the full reference inventory.
                excluded = reviewed | {k[:64] for k, refs in expected.items() if len(refs) > 1}
                for key, case in candidates.items():
                    if not case["archived"] and case["state"] == "READY" and key[:64] not in excluded:
                        case["expected"] = expected[key]
            matches, audit = confirmed_native_text(db, candidates)
        if native_aliases:
            from core.workspace.saved_coverage_audit import native_alias_results

            alias_cases = dict(_alias_candidates(pages, expected, history, prior, approved, compared))
            outcomes, alias_report = native_alias_results(db, alias_cases, reviewed)
        if native_text or native_aliases:
            if seals != verified_inputs(accepted, cumulative, native_aliases=native_aliases):
                raise ValueError("Native confirmation inputs changed")
    result = dict(revision=int(revision), archive_revision=summary["revision"],
                  pages=len(pages), references=sum(map(len, pages.values())),
                  invalid_references=invalid, coverage=Counter(), reasons=Counter(),
                  whole_page_digests=sorted({digest for _, digest in deltas}),
                  whole_page_matches=len(approved.keys() & pages.keys()),
                  comparison_digests=sorted({digest for _, digest, _ in comparisons}),
                  comparison_matches=len(compared.keys() & pages.keys()),
                  comparison_midnight=sum(compared[k][-1] == "midnight_24" for k in compared.keys() & pages.keys()),
                  states=Counter(), by_state=defaultdict(Counter), archived=0,
                  coverage_reasons=defaultdict(Counter), activity_by_state=defaultdict(Counter),
                  attendance=Counter(), outside_attendance=0, mixed_aliases=0,
                  attendance_reasons=defaultdict(Counter), attendance_events=0,
                  attendance_with_gaps=0, missing_archived=len(history.keys() - pages.keys()),
                  missing_cumulative=len(prior.keys() - pages.keys()),
                  events=0, event_counts_unknown=0,
                  pages_with_gaps=0, cumulative_supplied=cumulative is not None,
                  cumulative_matches=0)
    if native_text:
        result["native_text"] = dict(checked=len(candidates), confirmed=len(matches), outcomes=audit)
        if native_bound:
            result["native_text"]["bound"] = dict(checked=sum(v["archived"] for v in candidates.values()),
                                                  confirmed=len(matches & history.keys()))
        if native_month:
            monthly = {key for key, v in candidates.items() if v.get("whole_month")}
            result["native_text"]["month"] = dict(checked=len(monthly), confirmed=len(matches & monthly),
                                                 events=sum(candidates[k]["events"] for k in matches & monthly))
    if native_aliases:
        result["native_aliases"] = alias_report
    if details:
        result["items"] = []
    with progress_operation("Coverage | physical pages", total=len(pages)) as progress:
        for key in sorted(pages):
            refs = pages[key]
            old = history.get(key)
            counts = {r["events"] for r in refs}
            count = counts.pop() if len(counts) == 1 else None
            states = {r["state"] for r in refs}
            state = next(iter(states)) if len(states) == 1 else "mixed"
            source = ("ai_whole_page_delta" if key in approved else
                      "ai_whole_page_comparison" if key in compared else None)
            status, reason = _assess(refs, old, prior.get(key), count, source)
            if key in matches:
                status, reason = "confirmed", "native_text_match"
            alias_status = outcomes.get(key) if native_aliases else None
            if alias_status == "confirmed":
                status, reason = "confirmed", "native_alias_match"
            has_gaps = any(r["residual_gaps"] or r["geometry_gaps"] for r in refs)
            if states & {"READY", "REVIEW_REQUIRED"}:
                result["attendance"][status] += 1
                result["attendance_reasons"][status][reason] += 1
                result["attendance_events"] += count or 0
                result["attendance_with_gaps"] += has_gaps
            else:
                result["outside_attendance"] += 1
            result["mixed_aliases"] += len(refs) > 1 and (state == "mixed" or count is None)
            result["by_state"][state][status] += 1
            result["coverage"][status] += 1
            result["coverage_reasons"][status][reason] += 1
            activity = result["activity_by_state"][state]
            activity["events"] += count or 0
            activity["pages_with_events"] += bool(count)
            activity["undetermined_without_events"] += status == "undetermined" and count == 0
            activity["unknown_counts"] += count is None
            result["reasons"][reason] += 1
            result["states"][state] += 1
            result["archived"] += old is not None
            result["cumulative_matches"] += count is not None and prior.get(key) == count
            result["events"] += count or 0
            result["event_counts_unknown"] += count is None
            result["pages_with_gaps"] += has_gaps
            if details:
                result["items"].append(dict(
                    key=key, coverage=status, reason=reason, state=state, events=count,
                    archive_reason=old["reason"] if old else None, cumulative_events=prior.get(key),
                    references=refs))
                if alias_status:
                    result["items"][-1]["native_alias"] = alias_status
            progress.advance()
    return result
