"""Frozen E2 diagnostic pass or scoped preflight. Never writes to the live workspace."""

import argparse
from collections import Counter
from contextlib import closing, ExitStack
import json
import logging
from pathlib import Path
import sqlite3
from time import monotonic

from _bootstrap import bootstrap

bootstrap()

from preflight_targeted_ocr import geometry_guard
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import compact_progress, progress_operation
from core.pipeline.task_store import run_lease
from core.workspace import document_pass as work, global_parser_replay as replay
from core.workspace.document_blind import cohort
from core.workspace.e2 import checkpoint, identity, sample, storage

LOG = logging.getLogger(__name__)


def execute(folder, limit, op, check=None, revision=None):
    root = folder.parent.parent
    out = folder / "OP-E2-W"
    source = root / ".workspace.sqlite"
    legacy = folder / "OP-E2"
    with ExitStack() as stack:

        def opened(connection):
            return stack.enter_context(closing(connection))

        if check is None:
            stack.enter_context(run_lease(legacy / "job.lock"))
            out.mkdir(exist_ok=True)
            frozen = storage.freeze(source, out, op)
            db = opened(replay.ro(frozen))
            op.phase("E2-W | selector, aliases, protected history")
            groups, aliases = work.inventory(db, folder)
            old = opened(replay.ro(legacy / "results.sqlite"))
            cache = opened(sqlite3.connect(out / "results.sqlite"))
            storage.init(cache)
        else:
            cache = opened(replay.ro(out / "results.sqlite"))
            record = storage.read(cache, check)
            replay.need(record is not None, "missing_checkpoint")
            aliases = {(r["sha"], r["page"]) for r in record["rows"]}
        op.phase("E2-W | verify saved sources, 161 regional readings and blind controls")
        archive = work.medium.archive_index(folder.parent / "ocr-v6-medium-20261228")
        truth, excluded = cohort(root)
        history = work.regional(root, aliases)
        producer, compatible = identity.rules()
        if check is not None:
            replay.need(
                not record["simulate"] or record["rows"][0]["sha"] not in excluded,
                "blind_exclusion_changed",
            )
            op.phase("E2-W | current group preflight")
            live = opened(replay.ro(source))
            live.execute("begin")
            checkpoint.recheck(live, record, revision, archive, history, truth, producer)
            live.rollback()
            replay.need(replay.revision(live) == revision, "stale_revision")
            result = dict(
                status="CURRENT_HOLD",
                revision=revision,
                key=check,
                dep=record["dep"],
                documents=1,
                failed=0,
                output=str(out),
            )
            storage.publish(out / f"check-{check}-{revision}.json", result)
            op.finish(details=f"1 group CURRENT_HOLD output={out}")
            return result
        existing = {k for (k,) in old.execute("select key from results")}
        if existing and not compatible:
            LOG.warning("E2-W | legacy rules changed | no automatic imports")

        groups, chosen, sizes = sample.order(groups, existing)
        run = replay.new_run({"max_unmatched_examples_per_file": 0})
        ledger = fingerprint(archive[2])
        total = len(groups)
        op.phase(f"E2-W | {total} documents | legacy compatible={compatible}")
        counts, totals = Counter(), Counter()
        sampled = set()
        samples = []
        manifests = {}
        start = monotonic()
        for j, rows in enumerate(groups[:limit], 1):
            first = rows[0]
            key = sample.key(rows)
            simulate = (
                first["sha"] not in excluded
                and first["sha"] not in sampled
                and len(sampled) < 1000
                and not any(r["blind"] for r in rows)
            )
            op.set_activity(
                f"{j - 1}/{total} ({(j - 1) * 100 / total:.1f}%) | {key[:12]} refs={len(rows)} | reused={counts['reused']} migrated={counts['migrated']} failed={counts['failed']}"
            )
            try:
                record, kind, timing = checkpoint.process(
                    cache,
                    old,
                    db,
                    rows,
                    aliases,
                    manifests,
                    archive,
                    history,
                    truth,
                    simulate,
                    ledger,
                    producer,
                    compatible,
                    run,
                    geometry_guard,
                )
            except (ValueError, TypeError, KeyError, IndexError, AttributeError, OSError) as exc:
                record = checkpoint.error(cache, rows, exc)
                kind = "failed"
                if counts[kind] < 5:
                    LOG.warning(
                        "E2-W | %s %s unbound=%d",
                        key[:12],
                        record["reason"],
                        record["summary"]["unbound"],
                    )
            counts[kind] += 1
            if key in chosen and kind != "failed":
                measurement = sample.measure(cache, key, record, kind, timing)
                if measurement:
                    samples.append((sample.stratum(rows), len(rows), measurement))
            summary = record["summary"]
            if summary.get("simulated_pages"):
                sampled.add(first["sha"])
            totals.update(summary)
            op.advance()
            if j <= 3 or j % 20 == 0 or j == total or j == limit:
                if j <= 3 or j % 100 == 0 or j == total or j == limit:
                    replay.need(identity.rules()[0] == producer, "producer_changed")
                result = dict(
                    status="RUNNING",
                    documents=j,
                    total=total,
                    pending=total - j,
                    counts=counts,
                    failed=counts["failed"],
                    revision=identity.REVISION,
                    producer=producer,
                    compatible=compatible,
                    last_key=key,
                    totals=totals,
                    elapsed=monotonic() - start,
                    output=str(out),
                    sample=sample.report(samples, sizes),
                )
                if j == total or j == limit:
                    if j == total:
                        replay.need(totals["refs"] == 72590, "reference_total")
                    result["status"] = (
                        "PARTIAL"
                        if counts["failed"]
                        else "DIAGNOSTICS_FINISHED"
                        if j == total
                        else "CHECKPOINT"
                    )
                storage.publish(out / "progress.json", result)
                LOG.info(
                    "E2-W | %d/%d %.1f%% %.1fs pending=%d counts=%s",
                    j,
                    total,
                    j * 100 / total,
                    result["elapsed"],
                    total - j,
                    dict(counts),
                )
        op.finish(
            status="partial" if counts["failed"] else "success",
            details=f"{result['status']} {j}/{total} {dict(counts)} pending={total - j} output={out}",
        )
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--check")
    parser.add_argument("--revision", type=int)
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if (
        args.check == ""
        or (args.limit is not None and args.limit < 1)
        or bool(args.check) != (args.revision is not None)
        or (args.check and args.limit)
    ):
        parser.error("use positive --limit or --check KEY --revision N")
    setup_logging(args.verbose, force=True)
    with progress_operation("E2-W", interval=10) as op, compact_progress():
        result = execute(args.folder, args.limit, op, args.check, args.revision)
    print(
        json.dumps(result)
        if args.json
        else f"{result['status']} docs={result['documents']} failed={result['failed']} output={result['output']}"
    )
    return int(bool(result["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
