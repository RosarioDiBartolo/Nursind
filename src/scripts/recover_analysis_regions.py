"""Block-scoped orientation-bound recovery, exact current preflight by default."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analysis_recovery import build,execute,BLOCKS,MAX_PAGES
from core.workspace.geometry_recovery import need,verify,write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','cache','census','triage'):p.add_argument('--'+name,required=True,type=Path)
    for name in ('cache','census','triage'):p.add_argument('--'+name+'-sha',required=True)
    p.add_argument('--block',choices=BLOCKS,required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--offset',type=int,default=0)
    p.add_argument('--limit',type=int,default=MAX_PAGES)
    p.add_argument('--max-new',type=int,default=500)
    p.add_argument('--execute',action='store_true')
    p.add_argument('--inspect-only',action='store_true',help='preflight without writing a plan')
    a=p.parse_args(argv)
    out=a.workspace.resolve().parent/'diagnostics/adaptive-coverage-20261226/d12-analysis-recovery'/a.block
    plan=build(a.workspace,a.cache,a.cache_sha,a.census,a.census_sha,a.triage,a.triage_sha,a.block,a.revision,out,offset=a.offset,limit=a.limit)
    name=f"{a.revision}-{a.offset}-{a.limit}";path=out/f'plan-{name}.json'
    need(not (a.execute and a.inspect_only),'analysis_inspect_no_execution')
    if not a.inspect_only:
        if path.exists():need(verify(json.loads(path.read_bytes()))==plan,'analysis_plan_changed')
        else:write(path,plan)
    report=execute(a.workspace,plan,out,max_new=a.max_new) if a.execute else {'counts':plan['counts'],'total_pages':plan['total_pages'],'total_rows':plan['total_rows'],'plan_sha256':plan['checksum'],'publication':'none'}
    if a.execute:write(out/f'report-{name}.json',report)
    print(json.dumps(report,ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
