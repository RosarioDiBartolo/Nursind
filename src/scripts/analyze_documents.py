"""Analyze frozen extracted/parsed documents in one block; resumable, bounded, proposal-only."""
import argparse
import json
from pathlib import Path
import sys

from _bootstrap import bootstrap
bootstrap()
from core.workspace.analyze_documents import BLOCKS, execute


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run', required=True, choices=list(BLOCKS), help='Workspace block name')
    p.add_argument('--workspace', type=Path, default=Path('runs/.workspace.sqlite'))
    p.add_argument('--runs-root', type=Path, default=Path('runs'))
    p.add_argument('--census', type=Path)
    p.add_argument('--census-sha')
    p.add_argument('--resume', action='store_true')
    p.add_argument('--new-job', action='store_true')
    p.add_argument('--max-pages', type=int)
    p.add_argument('--max-seconds', type=float)
    p.add_argument('--max-iterations', type=int, default=3)
    p.add_argument('--batch-size', type=int, default=15)
    p.add_argument('--progress-every', type=int, default=100)
    args=p.parse_args(argv)
    if args.resume and args.new_job:p.error('choose --resume or --new-job, not both')
    if bool(args.census)!=bool(args.census_sha):p.error('census and census seal must be provided together')
    def log(info):
        print(json.dumps(info,ensure_ascii=False),flush=True)
    try:
        result=execute(args.workspace,args.runs_root,args.run,census_path=args.census,census_sha=args.census_sha,resume=args.resume,new_job=args.new_job,max_pages=args.max_pages,max_seconds=args.max_seconds,max_iterations=args.max_iterations,batch_size=args.batch_size,progress_every=args.progress_every,progress_fn=log)
    except (ValueError,RuntimeError) as exc:
        print(f'Analyze Documents: {exc}',file=sys.stderr)
        return 2
    return 0 if result['status']!='ERROR' else 1


if __name__=='__main__':raise SystemExit(main())
