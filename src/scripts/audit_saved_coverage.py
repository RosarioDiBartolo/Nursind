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

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("scope", "archive", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument("--compare", type=Path, help="Recheck an existing audit against live detail and AI receipts")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    start = time.monotonic()
    try:
        if args.output.exists():
            raise FileExistsError("choose a new report directory")
        if args.compare:
            from core.workspace.saved_coverage_refresh import refresh
            revision, rows = refresh(args.runs, args.scope, args.archive, args.compare)
        else:
            revision, rows = run(args.runs, args.scope, args.archive)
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
        print(text if args.json else f"Revision {revision}, {len(rows)} pages, {partial} changed. {args.output}")
        return 2 if partial else 0
    except Exception as exc:
        logger.error("Audit failed after %.1fs (%s) output=%s", time.monotonic()-start,
                     type(exc).__name__, args.output)
        if args.verbose:
            raise
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
