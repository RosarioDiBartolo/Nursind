"""Exact bounded default ROI subset, no full-lot plan or publication."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import need
from core.workspace.geometry_recovery_subset import build,execute,install_plan


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','cache','census','triage','prefilter','out'):
        p.add_argument('--'+name,required=True,type=Path)
    for name in ('cache','census','triage','prefilter'):
        p.add_argument('--'+name+'-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--historical-revision',required=True,type=int)
    p.add_argument('--max-fresh',type=int,default=30)
    p.add_argument('--max-historical',type=int,default=247)
    p.add_argument('--history-root',action='append',type=Path,default=[])
    p.add_argument('--execute',action='store_true')
    p.add_argument('--rebind-output',action='store_true')
    a=p.parse_args(argv)
    need('diagnostics' in a.out.resolve().parts,'output_must_be_diagnostics')
    def check():
        for name in ('cache','census','triage','prefilter'):
            need(file_digest(getattr(a,name))==getattr(a,name+'_sha'),'input_seal_mismatch')
    check()
    plan=build(a.workspace,a.cache,a.census,a.prefilter,a.prefilter_sha,a.triage,a.triage_sha,a.revision,a.historical_revision,
               max_fresh=a.max_fresh,max_historical=a.max_historical)
    install_plan(a.out/'plan.json',plan,allow_rebind=a.rebind_output)
    check()
    result=execute(a.workspace,a.cache,a.census,a.prefilter,a.prefilter_sha,a.triage,a.triage_sha,plan,a.out,history_paths=a.history_root) if a.execute else plan
    print(json.dumps({k:v for k,v in result.items() if k not in ('entries','holds','regions')},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
