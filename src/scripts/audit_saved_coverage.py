"""Show the historical archive by default. Use --current for Effective metadata only.

--current reports coverage across all physical pages regardless of classification.
With --json, coverage, coverage_reasons and activity_by_state cover all pages.
attendance and attendance_reasons retain the READY and REVIEW_REQUIRED subset.
Filters select keys by matching any reference. Each alias shows whether it matched.
Count-only matches are conditional. No page is reopened. Only --update-summary writes
the aggregate ULTIMA_RUN.md, using the cumulative CSV sealed by adjacent impronte.json.
--simulate-native SEED COUNT scores previously read native pages against a signed
baseline. COUNT is the expected number of distinct development documents.
--simulate-recovery SEED NATIVE OCR also scores empty grids, omission masks
and local candidates from saved OCR. Neither simulation changes any data.
--current --simulate-native-population assesses unarchived native pages in
memory, including possible additions on pages with no recorded events.
--json adds group counts and anonymous native outcomes.
--current --native-text --cumulative PATH also checks eligible nonempty
pages against saved native text. Only exact occurrence matches count as confirmed.
--native-bound adds previously bound conditional pages, checking saved text only.
--native-month additionally checks entire printed months with unresolved zones or inventories.
--native-aliases checks unarchived duplicates. With --native-bound it also verifies printed
notes on eligible single pages against the full month and sealed review exclusions.
It requires the sealed cumulative CSV and REVISIONI.csv beside the accepted directory.
"""
import argparse
from collections import Counter, defaultdict
import csv
import json
import logging
from pathlib import Path
import re
import time

from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.workspace.saved_coverage_audit import run
from core.workspace.saved_coverage_io import accepted_directory, pending_scope

logger = logging.getLogger(__name__)


def _show_current(args, accepted, report, filters, stamps):
    from core.workspace.saved_coverage_current import current

    start = time.monotonic()
    logger.info("Coverage | current Effective, filters=%s, output=stdout", ",".join(filters) or "all")
    with progress_operation("Coverage | current metadata") as progress:
        result = current(args.runs, accepted, report, cumulative=args.cumulative,
                         details=args.json or args.simulate_native_population, deltas=args.whole_page_delta,
                         comparisons=args.whole_page_comparison, native_text=args.native_text,
                         native_bound=args.native_bound, native_month=args.native_month,
                         native_aliases=args.native_aliases, **filters)
        if args.simulate_native_population:
            from core.workspace.saved_coverage_audit import simulate_population

            sim = simulate_population(args.runs, result, details=args.json)
            summary = " ".join(f"{key}={value}" for key, value in sim["summary"].items())
            cohorts = " ".join(f"{state}={g['undetermined']['native']}/{g['conditional']['native']}"
                               for state, g in sim["groups"].items() if any(c["native"] for c in g.values()))
            progress.phase("Coverage | simulated results to stdout", total=1)
            print(json.dumps(sim, sort_keys=True) if args.json else
                  f"Native population r{sim['revision']} | {sim['status']} | {summary} | "
                  f"native undetermined/conditional {cohorts or 'none'} | no writes")
            progress.advance()
            progress.finish(status=sim["status"], details=f"{summary} elapsed={time.monotonic()-start:.1f}s output=stdout")
            return 0 if sim["status"] == "success" else 2
        coverage = result["coverage"]
        counts = ", ".join(f"{key}={coverage[key]}" for key in
                           ("confirmed", "conditional", "undetermined", "incomplete"))
        invalid = result["invalid_references"]
        unknown = result["event_counts_unknown"]
        cumulative = result["cumulative_matches"] if result["cumulative_supplied"] else "not supplied"
        status = "partial" if invalid or unknown else "success"
        destination = "stdout"
        suffix = ""
        if args.native_text:
            suffix = f" Native text matches={result['native_text']['confirmed']}."
            if args.native_bound:
                bound = result["native_text"]["bound"]
                suffix += f" Including archive matches={bound['confirmed']}/{bound['checked']}."
            if args.native_month:
                monthly = result["native_text"]["month"]
                suffix += f" Of which full months={monthly['confirmed']}/{monthly['checked']}."
        if args.native_aliases:
            aliases = result["native_aliases"]
            suffix += (f" Native aliases={aliases['confirmed']}/{aliases['checked']}, "
                       f"held={aliases['held']}, month-only (not confirmed)={aliases['month_only']}.")
        if args.update_summary and status == "success":
            from core.workspace.saved_coverage_summary import publish

            progress.phase("Coverage | validate and replace ULTIMA_RUN.md", total=1)
            path = publish(result, args.runs, accepted, args.cumulative, stamps,
                           args.whole_page_delta, args.whole_page_comparison)
            result["summary"] = destination = str(path)
            suffix += f" {path}"
            progress.advance()
        progress.phase("Coverage | stdout", total=1)
        print(json.dumps(result, sort_keys=True) if args.json else
              f"Effective {result['revision']}, archive {result['archive_revision']}, "
              f"{result['pages']} physical pages ({result['references']} references), "
              f"all pages: {counts}, READY + REVIEW_REQUIRED={sum(result['attendance'].values())}, "
              f"outside={result['outside_attendance']}, mixed aliases={result['mixed_aliases']}, "
              f"archived={result['archived']}, cumulative={cumulative}, "
              f"whole-page index matches={result['whole_page_matches']}, "
              f"comparison matches={result['comparison_matches']}, "
              f"all events={result['events']} (unknown pages={unknown}), "
              f"pages with gaps={result['pages_with_gaps']}, invalid references={invalid}.{suffix}")
        progress.advance()
        progress.finish(status=status, details=f"pages={result['pages']} {counts} archived={result['archived']} "
                        f"invalid={invalid} unknown counts={unknown} elapsed={time.monotonic()-start:.1f}s "
                        f"output={destination}")
    return 2 if status == "partial" else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--simulate-native", nargs=2, metavar=("SEED", "COUNT"),
                       help="Read-only replay of reviewed native pages in recovery/REVISIONI.csv")
    modes.add_argument("--simulate-recovery", nargs=3, metavar=("SEED", "NATIVE", "OCR"),
                       help="Use explicit native and OCR cohort sizes, skip partial readings, simulate omissions")
    for name in ("scope", "archive", "output"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--runs", type=Path, default=Path("runs"),
                        help="Workspace folder. Recovery is beside runs, or inside a custom-named workspace.")
    parser.add_argument("--compare", type=Path, help="Recheck an existing audit against live detail and AI receipts")
    lookup = parser.add_argument_group("Read-only Effective lookup (requires --current)")
    lookup.add_argument("--current", action="store_true", help="Consult current metadata without replay or export")
    lookup.add_argument("--simulate-native-population", action="store_true",
                        help="Read-only native proposals on unarchived undetermined and conditional pages")
    lookup.add_argument("--native-text", action="store_true",
                        help="Confirm exact native text on unique nonarchived pages with sealed cumulative counts")
    lookup.add_argument("--native-bound", action="store_true",
                        help="Extend --native-text to bound conditional pages and verify exact word anchors")
    lookup.add_argument("--native-month", action="store_true",
                        help="Also verify full native months for unresolved zones or inventories on unique pages")
    lookup.add_argument("--native-aliases", action="store_true",
                        help="Check every duplicate against cells and month. With --native-bound, also verify "
                             "eligible single-page notes against the full month")
    lookup.add_argument("--block", help="Exact block directory")
    lookup.add_argument("--lot", help="Exact lot path or lot directory under the block")
    lookup.add_argument("--employee", help="Exact employee_id, not a name")
    lookup.add_argument("--page", type=int, help="One-based document page, combine with --sha256 for one key")
    lookup.add_argument("--sha256", help="Lowercase SHA-256 of the source PDF")
    lookup.add_argument("--cumulative", type=Path, help="Optional semicolon CSV (key, eventi), counts only")
    lookup.add_argument("--whole-page-delta", nargs=2, action="append", default=[], metavar=("PATH", "SHA256"),
                        help="Repeatable sealed index. Supply only after checking whole-page request hashes")
    lookup.add_argument("--whole-page-comparison", nargs=3, action="append", default=[],
                        metavar=("INDEX", "SHA256", "CAMPAIGN_DIR"),
                        help="Repeatable approved full-page comparison, checked against campaign receipts")
    lookup.add_argument("--update-summary", action="store_true",
                        help="Replace recovery/ULTIMA_RUN.md only after a complete, unfiltered lookup")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    filters = {k: vars(args)[k] for k in ("block", "lot", "employee", "page", "sha256")
               if vars(args)[k] is not None}
    simulation = args.simulate_native or args.simulate_recovery
    if args.native_month and not args.native_bound:
        parser.error("--native-month requires --native-bound")
    if args.native_bound and not args.native_text:
        parser.error("--native-bound requires --native-text")
    if (args.native_text or args.native_aliases) and (
            not args.current or not args.cumulative or args.simulate_native_population):
        parser.error("Native evidence requires --current and --cumulative without simulation")
    if args.simulate_native_population and (not args.current or args.update_summary):
        parser.error("--simulate-native-population requires --current without --update-summary")
    if simulation:
        if (args.current or args.scope or args.archive or args.output or args.compare
                or not all(re.fullmatch(r"[1-9]\d{0,6}", n) for n in simulation[1:])):
            parser.error("simulation needs positive counts and cannot be combined with other modes")
    if not args.current and (filters or args.cumulative or args.whole_page_delta or args.whole_page_comparison):
        parser.error("lookup options require --current")
    if args.update_summary and (not args.current or not args.cumulative or filters):
        parser.error("--update-summary requires --current and --cumulative without filters")
    if args.current and any((args.scope, args.archive, args.output, args.compare)):
        parser.error("--current cannot be combined with incremental audit options")
    if args.page is not None and args.page < 1:
        parser.error("--page must be positive")
    if args.sha256 is not None and not re.fullmatch("[0-9a-f]{64}", args.sha256):
        parser.error("invalid --sha256")
    setup_logging(args.verbose)
    start = time.monotonic()
    try:
        if simulation:
            from core.workspace.saved_coverage_audit import simulate_native

            seed, count, *ocr = simulation
            result = simulate_native(args.runs, seed, int(count), ocr=int(ocr[0]) if ocr else 0)
            summary = " ".join(f"{k}={v}" for k, v in result["summary"].items())
            mode = "Recovery" if ocr else "Native"
            print(json.dumps(result, sort_keys=True) if args.json else
                  f"{mode} simulation r{result['baseline']} | {result['status']} | {summary} | no writes")
            return 0 if result["status"] == "success" else 2
        accepted = accepted_directory(args.runs)
        logger.info("Saved coverage: loading archived results from %s", accepted)
        with progress_operation("Load closed cohort", total=None):
            stamps = None
            if args.update_summary:
                from core.workspace.saved_coverage_summary import verified_inputs

                stamps = verified_inputs(accepted, args.cumulative, native_aliases=args.native_aliases)
            report = json.loads((accepted / "summary.json").read_bytes())
            if not (accepted / "pages.csv").is_file():
                raise FileNotFoundError("missing closed cohort")
            if not args.scope and any((args.compare, args.archive, args.output)):
                parser.error("--scope required for incremental audit")
            pending, reused = pending_scope(args.scope, accepted) if args.scope else ({}, set())
        if args.current:
            return _show_current(args, accepted, report, filters, stamps)
        if not pending:
            count = len(reused) if args.scope else report["pages"]
            if not count:
                raise ValueError("empty scope")
            result = dict(reused=count, processed=0, archive=str(accepted),
                          revision=report["revision"], scope="closed cohort")
            if not args.scope:
                result.update(reasons=report["reasons"], lots=report["lots"])
            logger.info("Saved coverage success reused=%d processed=0 elapsed=%.1fs output=%s",
                        count, time.monotonic()-start, accepted)
            print(json.dumps(result) if args.json else
                  f"Revision {report['revision']}, {count} archived pages, 0 rechecked. {accepted}")
            return 0
        if not args.output or not args.archive:
            parser.error("--archive and --output required for new pages")
        logger.info("Incremental coverage: %d closed, %d pending", len(reused), len(pending))
        if args.output.exists():
            raise FileExistsError("choose a new report directory")
        if args.compare:
            from core.workspace.saved_coverage_refresh import refresh
            revision, rows = refresh(args.runs, pending, args.archive, args.compare)
        else:
            revision, rows = run(args.runs, pending, args.archive)
        if not rows:
            raise ValueError("empty scope")
        with progress_operation("Publish coverage reports", total=3) as progress:
            counts = Counter(x["reason"] for x in rows)
            lots = defaultdict(Counter)
            for x in rows:
                lots[x["lot"]][x["reason"]] += 1
            args.output.mkdir(parents=True)
            with (args.output / "pages.csv").open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=rows[0], delimiter=";")
                writer.writeheader()
                writer.writerows(rows)
            progress.advance()
            summary = dict(revision=revision, pages=len(rows), reasons=counts, lots=lots,
                           reused=len(reused), archive=str(accepted),
                           eu_flags=sum(x["reason"].startswith("bound_") and int(x["eu"] or 0) > 0
                                        for x in rows), output=str(args.output))
            text = json.dumps(summary, ensure_ascii=False, sort_keys=True)
            (args.output / "summary.json").write_text(text, encoding="utf-8")
            progress.advance()
            with (args.output / "lots.csv").open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.writer(stream, delimiter=";")
                writer.writerow(["lot", "total", *sorted(counts)])
                for lot, values in sorted(lots.items()):
                    writer.writerow([lot, sum(values.values()), *(values[k] for k in sorted(counts))])
            progress.advance()
        partial = counts["alias_changed"] + counts["projection_changed"]
        logger.info("Audit %s revision=%s processed=%d changed=%d elapsed=%.1fs output=%s",
                    "partial" if partial else "success", revision, len(rows), partial,
                    time.monotonic()-start, args.output)
        print(text if args.json else f"Revision {revision}, {len(rows)} pages, {partial} changed, "
              f"{len(reused)} archived. {args.output}")
        return 2 if partial else 0
    except Exception as exc:
        logger.error("Audit failed after %.1fs (%s) output=%s", time.monotonic()-start,
                     type(exc).__name__, args.output)
        if args.verbose:
            raise
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
