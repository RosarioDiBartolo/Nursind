"""Supervise Blocco 2 from scan through the employee summary, with persistent gates."""
import argparse
import logging
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.supervisor import STAGES, supervise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--block', type=Path, default=Path(__file__).resolve().parents[2] / 'runs/Blocco 2')
    parser.add_argument('--only', nargs='+', default=[])
    parser.add_argument('--start-from')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument("--defer-gaps", action="store_true", help="Collect parsing gaps and continue with independent lots after technical failures.")
    parser.add_argument("--through", choices=STAGES, default=STAGES[-1])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    result = supervise(args.block, only=args.only, start_from=args.start_from, dry_run=args.dry_run, defer_gaps=args.defer_gaps, through=args.through)
    if result["status"] == "interrupted":
        return 130
    return 2 if result['status'] == 'blocked' else 0


if __name__ == '__main__':
    raise SystemExit(main())
