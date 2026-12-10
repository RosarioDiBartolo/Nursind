"""Supervise Blocco 2 from scan through filter_midnight, with persistent gates."""
import argparse
import logging
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.supervisor import STAGES, supervise
from core.pipeline.runner import SEMANTIC_STEP_ORDER


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--block', type=Path, default=Path(__file__).resolve().parents[2] / 'runs/Blocco 2')
    parser.add_argument('--only', nargs='+', default=[])
    parser.add_argument('--start-from')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--events-only', action='store_true', help='Run only version-aware Extract Events')
    parser.add_argument('--force', action='store_true', help='Republish all selected event lots; reuse compatible checkpoints')
    parser.add_argument('--retry-incomplete', action='store_true', help='Revisit incomplete event publications')
    parser.add_argument('--only-incomplete-pages', action='store_true', help='Reparse only non-complete pages; preserve unchanged complete pages and provenance')
    parser.add_argument("--defer-gaps", action="store_true", help="Collect parsing gaps and continue independent lots")
    parser.add_argument("--semantic-v2", action="store_true", help="Use generation-aware semantic stages")
    parser.add_argument("--through", choices=tuple(dict.fromkeys((*STAGES, *SEMANTIC_STEP_ORDER))), default=STAGES[-1])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    order = SEMANTIC_STEP_ORDER if args.semantic_v2 else STAGES
    if args.through not in order:
        parser.error('--through must name a stage of the selected pipeline')
    if args.semantic_v2 and (args.events_only or args.only_incomplete_pages or args.force or args.retry_incomplete):
        parser.error('Selective legacy block events cannot be combined with --semantic-v2; use the unified runner for selective parsing')
    if args.only_incomplete_pages and args.force:
        parser.error('--only-incomplete-pages and --force are mutually exclusive')
    if args.events_only or args.only_incomplete_pages:
        from core.pipeline.block_events import run_block_events
        result = run_block_events(args.block, only=args.only, start_from=args.start_from,
                                  dry_run=args.dry_run, force=args.force,
                                  retry_incomplete=args.retry_incomplete,
                                  only_incomplete_pages=args.only_incomplete_pages)
        logging.info('Events summary: %s', result['summary'])
        return 130 if result['status'] == 'interrupted' else 2 if result['status'] == 'failed' else 0
    if args.force or args.retry_incomplete:
        parser.error('--force and --retry-incomplete require --events-only')
    result = supervise(args.block, only=args.only, start_from=args.start_from, dry_run=args.dry_run,
                       defer_gaps=args.defer_gaps, through=args.through, semantic=args.semantic_v2)
    if result["status"] == "interrupted":
        return 130
    return 2 if result['status'] == 'blocked' else 0


if __name__ == '__main__':
    raise SystemExit(main())
