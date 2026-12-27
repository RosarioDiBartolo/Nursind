"""Reanalyze immutable local recovery receipts against an existing Analyze job."""
import argparse
import json
from pathlib import Path
import sys
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analyze_documents import BLOCKS
from core.workspace.analysis_reanalysis_bridge import execute


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run',required=True,choices=list(BLOCKS))
    p.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'))
    p.add_argument('--runs-root',type=Path,default=Path('runs'))
    p.add_argument('--job-id')
    p.add_argument('--max-pages',type=int,default=1000)
    p.add_argument('--max-seconds',type=float,default=180)
    p.add_argument('--out',type=Path,help='Separate diagnostic directory; default block analysis directory')
    p.add_argument('--dry-run',action='store_true',help='No sidecar or canonical writes')
    a=p.parse_args(argv)
    try:
        report=execute(a.workspace,a.runs_root,a.run,job_id=a.job_id,max_pages=a.max_pages,max_seconds=a.max_seconds,dry_run=a.dry_run,out=a.out)
    except (ValueError,OSError,RuntimeError) as exc:
        print(f'Reanalyze Documents: {exc}',file=sys.stderr);return 2
    print(json.dumps(report,ensure_ascii=False),flush=True)
    return 0 if report['status']!='ERROR' else 1


if __name__=='__main__':raise SystemExit(main())
