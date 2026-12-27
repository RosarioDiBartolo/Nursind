"""Continue the complete strict-high malformed ROI cohort, no publication."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import need
from core.workspace.geometry_recovery_high_full import build,execute,install_plan


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','cache','census','triage','pilot','out'):
        p.add_argument('--'+name,required=True,type=Path)
    for name in ('cache','census','triage','pilot-plan','pilot-report'):
        p.add_argument('--'+name+'-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--historical-revision',type=int,help='Exact sealed historical triage/census revision; rebind only unchanged lots using current refreshed cache')
    p.add_argument('--max-fresh',type=int,default=146)
    p.add_argument('--execute',action='store_true')
    p.add_argument('--rebind-output',action='store_true',help='Archive previous plan and resume exact unchanged task IDs after later manual-evidence revision')
    a=p.parse_args(argv)
    need('diagnostics' in a.out.resolve().parts and a.out.resolve()!=a.pilot.resolve(),'output_must_be_separate_diagnostics')
    def check():
        for name in ('cache','census','triage'):
            need(file_digest(getattr(a,name))==getattr(a,name+'_sha'),'input_seal_mismatch')
    check()
    plan=build(a.workspace,a.cache,a.census,a.triage,a.triage_sha,a.pilot,a.pilot_plan_sha,a.pilot_report_sha,a.revision,max_fresh=a.max_fresh,historical_revision=a.historical_revision)
    path=a.out/'plan.json'
    install_plan(path,plan,allow_rebind=a.rebind_output)
    check()
    result=execute(a.workspace,a.cache,a.census,a.triage,a.triage_sha,a.pilot,a.pilot_plan_sha,a.pilot_report_sha,plan,a.out) if a.execute else plan
    print(json.dumps({k:v for k,v in result.items() if k not in ('tasks','holds','regions','prior_receipts','prior_regions')},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
