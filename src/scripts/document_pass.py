"""Read-only E2/C2 saved evidence pass. Output is diagnostic, never an OCR plan."""

import argparse
from collections import Counter
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
import traceback

from _bootstrap import bootstrap

bootstrap()
from preflight_targeted_ocr import geometry_guard
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation, compact_progress
from core.pipeline.task_store import run_lease
from core.workspace import document_pass as work, global_parser_replay as replay
from core.workspace.document_blind import cohort

LOG = logging.getLogger(__name__)


def publish(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf8")
    tmp.replace(path)


def execute(folder, limit, op):
    root = folder.parent.parent
    out = folder / "OP-E2"
    out.mkdir(exist_ok=True)
    with (
        run_lease(out / "job.lock"),
        closing(replay.ro(root / ".workspace.sqlite")) as db,
        closing(sqlite3.connect(out / "results.sqlite")) as cache,
    ):
        cache.execute(
            "create table if not exists results(key text primary key,dep text,summary text,payload blob)"
        )
        revision = replay.revision(db)
        op.phase("E2 | inventory, aliases and preservation")
        groups, aliases = work.inventory(db, folder)
        op.phase("E2 | saved receipts")
        archive = work.medium.archive_index(folder.parent / "ocr-v6-medium-20261228")
        truth, excluded = cohort(root)
        op.phase("E2 | historical and regional receipt verification")
        history = work.regional(root, aliases)
        LOG.info(
            "E2 | verified 161 regional readings, 29 manual controls, %d physical pages",
            len(aliases),
        )
        run = replay.new_run({"max_unmatched_examples_per_file": 0})
        rules = fingerprint(
            [
                replay.current_parser(),
                *[
                    file_digest(p)
                    for p in [
                        Path(__file__),
                        Path(__file__).with_name("preflight_targeted_ocr.py"),
                        *sorted(Path(work.__file__).parent.glob("*.py")),
                    ]
                ],
            ]
        )
        ledger = fingerprint(archive[2])
        total = len(groups)
        op.phase("E2 | parse, expectations and F3", total=total)
        start = time.monotonic()
        totals = Counter()
        manifests = {}
        sampled = set()
        reused = failed = 0
        for j, rows in enumerate(groups[:limit], 1):
            first = rows[0]
            lot, doc = first["lot"], first["doc"]
            handle = Path(doc).stem.split("__")[-1][-12:]
            key = fingerprint([lot, doc])
            simulate = (
                first["sha"] not in excluded | sampled
                and len(sampled) < 1000
                and not any(r["blind"] for r in rows)
            )
            op.set_activity(f"{handle} | {len(rows)} refs | reused={reused} failed={failed}")
            replay.need(replay.revision(db) == revision, "workspace_changed")
            if lot not in manifests:
                manifests[lot] = json.loads(
                    db.execute("select manifest from lots where id=?", (lot,)).fetchone()[0]
                )
            inputs = [
                Path(doc),
                *[
                    archive[0] / "pages" / r["sha"] / f"{r['page']:05d}.json.gz"
                    for r in rows
                    if r["medium_present"]
                ],
            ]
            dep = fingerprint(
                [
                    revision,
                    rules,
                    ledger,
                    simulate,
                    [truth.get((lot, r["ref"])) for r in rows],
                    rows,
                    manifests[lot]["document_hashes"][doc],
                    [file_digest(p) if p.is_file() else None for p in inputs],
                    [
                        [h["receipt_sha256"] for h in history.get((r["sha"], r["page"]), [])]
                        for r in rows
                    ],
                ]
            )
            hit = cache.execute(
                "select summary from results where key=? and dep=?", (key, dep)
            ).fetchone()
            if hit:
                summary = json.loads(hit[0])
                reused += 1
            else:
                try:
                    pages = work.document(
                        db,
                        rows,
                        archive,
                        history,
                        run,
                        geometry_guard,
                        manifests[lot],
                        truth,
                        simulate,
                    )
                    summary = work.summarize(pages)
                    record = dict(
                        handle=handle,
                        revision=revision,
                        key=key,
                        dep=dep,
                        rules=rules,
                        summary=summary,
                        pages=pages,
                        status="HOLD",
                    )
                except Exception as exc:
                    failed += 1
                    if failed <= 5:
                        LOG.warning("E2 %s failed %s", handle, type(exc).__name__)
                    summary = dict(refs=len(rows), errors=len(rows))
                    record = dict(
                        handle=handle,
                        status="ERROR",
                        error=type(exc).__name__,
                        frames=[
                            (Path(x.filename).name, x.lineno)
                            for x in traceback.extract_tb(exc.__traceback__)
                        ],
                        pages=[dict(page=r["page"], status="ERROR") for r in rows],
                    )
                replay.need(replay.revision(db) == revision, "workspace_changed")
                with cache:
                    cache.execute(
                        "insert or replace into results values(?,?,?,?)",
                        (
                            key,
                            dep if record["status"] != "ERROR" else None,
                            json.dumps(summary),
                            replay.packed(record),
                        ),
                    )
                if j <= 3:
                    publish(out / f"{handle}.json", record)
            if summary.get("simulated_pages"):
                sampled.add(first["sha"])
            op.advance()
            totals.update(summary)
            elapsed = time.monotonic() - start
            progress = dict(
                status="E2_GROUP_READY" if j == 1 and not failed else "RUNNING",
                pid=os.getpid(),
                revision=revision,
                rules=rules,
                documents=j,
                total=total,
                physical=len(aliases),
                pending=total - j,
                failed=failed,
                reused=reused,
                elapsed=elapsed,
                rate=j / elapsed,
                eta_seconds=(total - j) * elapsed / j if j > reused + 2 else None,
                last=handle,
                group=summary,
                totals=totals,
                output=str(out),
            )
            if j <= 3 or j % 20 == 0 or failed and not j % 5:
                publish(folder / "OP-E2-progress.json", progress)
                LOG.info(
                    "%s | %s | %.2f docs/s | refs=%s candidates=%s errors=%s",
                    op.message(),
                    handle,
                    j / elapsed,
                    totals["refs"],
                    totals["candidate"],
                    failed,
                )
            if j == 1:
                publish(out / "first.json", progress)
                if failed:
                    break
        if j == total:
            replay.need(totals["refs"] == 72590, "final_reference_total")
        if failed:
            progress["status"] = "PARTIAL"
        elif j == total:
            progress["status"] = "DIAGNOSTICS_FINISHED"
        elif j > 1:
            progress["status"] = "CHECKPOINT"
        publish(folder / "OP-E2-progress.json", progress)
        op.finish(
            status="partial" if failed else "success",
            details=f"{j}/{total} reused={reused} failed={failed} pending={total - j} output={out}",
        )
        return progress


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("positive limit required")
    setup_logging(args.verbose, force=True)
    with progress_operation("E2 documents", interval=10) as op, compact_progress():
        result = execute(args.folder, args.limit, op)
    print(
        json.dumps(result)
        if args.json
        else f"{result['status']} docs={result['documents']} refs={result['totals']['refs']} failed={result['failed']} output={result['output']}"
    )
    return int(bool(result["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
