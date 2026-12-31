"""Audit archived coverage without publishing any page decisions."""
import argparse
from collections import Counter, defaultdict
import csv
import json
import logging
from pathlib import Path
import time

from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.workspace.saved_coverage_audit import run
from core.workspace.saved_coverage_io import pending_scope

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("scope", "archive", "output"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument("--compare", type=Path, help="Recheck an existing audit against live detail and AI receipts")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    start = time.monotonic()
    try:
        accepted = args.runs / "diagnostics/saved-coverage/accepted"
        logger.info("Saved coverage: loading archived results from %s", accepted)
        with progress_operation("Load closed cohort", total=None):
            report = json.loads((accepted / "summary.json").read_bytes())
            if not (accepted / "pages.csv").is_file():
                raise FileNotFoundError("missing closed cohort")
            if not args.scope and any((args.compare, args.archive, args.output)):
                parser.error("--scope required for incremental audit")
            pending, reused = pending_scope(args.scope, accepted) if args.scope else ({}, set())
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
