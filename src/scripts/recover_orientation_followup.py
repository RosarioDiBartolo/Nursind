"""Preflight/execute only independently orientation-bound strong historical ROIs."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analysis_orientation_followup import build,execute
from core.workspace.geometry_recovery import write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',required=True,type=Path)
    p.add_argument('--analysis-db',required=True,type=Path)
    p.add_argument('--job-id',required=True)
    p.add_argument('--block',choices=('Blocco 1','Blocco 2-input'),required=True)
    p.add_argument('--report',required=True,type=Path)
    p.add_argument('--report-sha',required=True)
    p.add_argument('--max-fresh',type=int,default=100)
    p.add_argument('--execute',action='store_true')
    a=p.parse_args(argv);runs=a.workspace.resolve().parent
    plan=build(a.workspace,runs,a.block,a.analysis_db,a.job_id,a.report,a.report_sha,max_fresh=a.max_fresh)
    out=runs/'diagnostics/adaptive-coverage-20261226/d12-targeted-queue/orientation-followup'
    write(out/f"plan-{plan['block']}-{plan['checksum']}.json",plan)
    result=execute(a.workspace,runs,a.analysis_db,plan) if a.execute else {k:v for k,v in plan.items() if k not in ('planned','holds')}
    if a.execute:write(out/f"report-{plan['block']}-{plan['checksum']}.json",result)
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
