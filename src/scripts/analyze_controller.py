"""Replay verified local evidence into the opt-in virtual iterative controller."""
import argparse
import json
from pathlib import Path
import sys
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analyze_documents import BLOCKS
from core.workspace.analysis_controller_bridge import execute


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run',required=True,choices=list(BLOCKS))
    p.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'))
    p.add_argument('--runs-root',type=Path,default=Path('runs'))
    p.add_argument('--job-id')
    p.add_argument('--max-pages',type=int,default=100)
    p.add_argument('--max-seconds',type=float,default=180)
    p.add_argument('--max-passes',type=int,default=3)
    p.add_argument('--max-receipts',type=int,default=30)
    p.add_argument('--max-regions',type=int,default=20)
    p.add_argument('--attestations',type=Path,help='Explicit independently reviewed bundle under runs/diagnostics')
    p.add_argument('--attestations-sha256',help='Externally pinned SHA256 of reviewed bundle')
    p.add_argument('--dry-run',action='store_true')
    a=p.parse_args(argv)
    try:
        report=execute(a.workspace,a.runs_root,a.run,job_id=a.job_id,max_pages=a.max_pages,max_seconds=a.max_seconds,max_passes=a.max_passes,max_receipts=a.max_receipts,max_regions=a.max_regions,attestations_path=a.attestations,attestations_sha=a.attestations_sha256,dry_run=a.dry_run)
    except (ValueError,OSError,RuntimeError) as exc:
        print(f'Analyze Controller: {exc}',file=sys.stderr);return 2
    print(json.dumps(report,ensure_ascii=False),flush=True);return 0


if __name__=='__main__':raise SystemExit(main())
