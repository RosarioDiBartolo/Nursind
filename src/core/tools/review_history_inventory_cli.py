"""Bounded/resumable local review-history diagnostic; never opens an operational queue."""
import argparse
import json
from hashlib import sha256
import logging
from pathlib import Path
from time import sleep

from core.drive.fs_utils import atomic_output
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.tools.review_history_inventory import ReviewInventory, TABLES, MAX_CHUNK

logger = logging.getLogger(__name__)


def _save(path, value):
    with atomic_output(path, mode='w', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=Path('runs/.workspace.sqlite'))
    parser.add_argument('--runs', type=Path, default=Path('runs'))
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--receipt-plan', type=Path)
    parser.add_argument('--receipt-plan-sha256')
    parser.add_argument('--max-chunks', type=int, default=1)
    parser.add_argument('--chunk-size', type=int, default=8)
    parser.add_argument('--max-receipts', type=int, default=2)
    parser.add_argument('--pause-seconds', type=float, default=2)
    parser.add_argument('--checkpoint-every', type=int, default=1)
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--seed-checkpoint', type=Path)
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args(argv)
    if not 1 <= args.chunk_size <= MAX_CHUNK or args.max_chunks < 0 or args.max_receipts < 0 or args.pause_seconds < 0 or args.checkpoint_every < 1:
        parser.error('Invalid bounded history limits')
    if args.resume and args.seed_checkpoint:
        parser.error('Choose either --resume or --seed-checkpoint')
    if bool(args.receipt_plan) != bool(args.receipt_plan_sha256):
        parser.error('Receipt plan requires its expected SHA256')
    plan = None
    if args.receipt_plan:
        raw = args.receipt_plan.read_bytes()
        if sha256(raw).hexdigest() != args.receipt_plan_sha256:
            parser.error('Receipt plan SHA256 mismatch')
        plan=json.loads(raw.decode('utf-8-sig'))
    setup_logging(args.verbose)
    args.out.mkdir(parents=True, exist_ok=True)
    checkpoint = args.out / 'checkpoint.json'
    if args.resume:
        inventory = ReviewInventory.resume(json.loads(checkpoint.read_text(encoding='utf-8')))
    else:
        if checkpoint.exists():
            parser.error('Checkpoint exists: use --resume or a new diagnostic directory')
        inventory = ReviewInventory.resume(json.loads(args.seed_checkpoint.read_text(encoding='utf-8'))) if args.seed_checkpoint else ReviewInventory()
    count = 0
    with progress_operation('Review history | bounded read-only', total=args.max_chunks+args.max_receipts) as progress:
        for _ in range(args.max_chunks):
            # Alternate table chunks to surface detached-source blockers early.
            pending = [table for table in TABLES if table not in inventory.finished]
            if not pending:
                break
            table = min(pending, key=lambda x: inventory.counts[x])
            progress.set_activity(f'bounded SQLite slice: {table}')
            inventory.scan_chunk(args.workspace,args.runs,table,limit=args.chunk_size)
            count += 1
            if count % args.checkpoint_every == 0:
                _save(checkpoint,inventory.checkpoint())
            logger.info('Review history | chunk=%d | table=%s | total_rows=%d | unresolved=%d',
                        count,table,inventory.counts[table],len(inventory.history.unresolved))
            progress.advance()
            if args.pause_seconds:
                progress.set_activity('throttle between read-only chunks')
                sleep(args.pause_seconds)
        if args.receipt_plan:
            for entry in [x for x in plan['verified_artifacts'] if x['sha256'] not in inventory.verified_artifacts][:args.max_receipts]:
                progress.set_activity('verify existing reviewed artifact')
                inventory.ingest_exposure(Path(entry['path']),entry['sha256'],receipt_id=entry['id'])
                _save(checkpoint,inventory.checkpoint())
                progress.advance()
        summary=inventory.summary()
        summary['receipt_plan_sha256']=args.receipt_plan_sha256
        summary['pending_receipt_sources']=len(plan.get('pending_sources', ())) if plan else None
        summary['publication']='DIAGNOSTIC_ONLY'
        summary['global_release']='BLOCKED_PENDING_INDEPENDENT_CATALOG_ATTESTATION'
        _save(checkpoint,inventory.checkpoint())
        _save(args.out/'summary.json',summary)
        progress.finish(details=f'pages={summary["reviewed_physical_pages"]} | unresolved={summary["unresolved_receipts"]} | publication=none | output={args.out}')
    if args.json:
        print(json.dumps(summary,ensure_ascii=False))
    else:
        print(f'Review history diagnostic | protected={summary["reviewed_physical_pages"]} | unresolved={summary["unresolved_receipts"]} | release=BLOCKED | {args.out / "summary.json"}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
