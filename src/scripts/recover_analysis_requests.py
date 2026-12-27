"""Bounded Analyze Documents regional recovery, no operational publication."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analysis_request_recovery import run_bounded,output_root
from core.workspace.geometry_recovery import write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',required=True,type=Path)
    p.add_argument('--analysis-db',required=True,type=Path)
    p.add_argument('--job-id',required=True)
    p.add_argument('--block',required=True,choices=('Blocco 1','Blocco 2-input'))
    p.add_argument('--max-new',type=int,default=30)
    p.add_argument('--max-seconds',type=float,default=120)
    p.add_argument('--max-pages',type=int,default=40)
    p.add_argument('--page-offset',type=int,default=0)
    p.add_argument('--execute',action='store_true')
    p.add_argument('--focus',choices=('all','ink','token'),default='all')
    a=p.parse_args(argv);root=a.workspace.resolve().parent
    result=run_bounded(a.workspace,root,a.block,a.analysis_db,a.job_id,max_new=a.max_new,max_seconds=a.max_seconds,max_pages=a.max_pages,page_offset=a.page_offset,focus=a.focus,execute=a.execute)
    if a.execute:write(output_root(root,a.block)/f"report-{result['workspace_revision']}-{result['checksum']}.json",result)
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
