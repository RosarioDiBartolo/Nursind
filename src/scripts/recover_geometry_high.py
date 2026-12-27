"""Opt-in bounded high-confidence malformed-clock ROI pilot; plan-only default."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import need,write
from core.workspace.geometry_recovery_high import build,execute


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','cache','census','triage','out'):
        p.add_argument('--'+name,required=True,type=Path)
    for name in ('cache','census','triage'):
        p.add_argument('--'+name+'-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--limit',type=int,default=30)
    p.add_argument('--execute',action='store_true')
    a=p.parse_args(argv)
    need('diagnostics' in a.out.resolve().parts,'output_must_be_diagnostics')
    def check():
        for name in ('cache','census','triage'):
            need(file_digest(getattr(a,name))==getattr(a,name+'_sha'),'input_seal_mismatch')
    check()
    plan=build(a.workspace,a.cache,a.census,a.triage,a.triage_sha,a.revision,limit=a.limit)
    path=a.out/'plan.json'
    if path.exists():need(json.loads(path.read_bytes())==plan,'different_plan_use_new_output')
    else:write(path,plan)
    check()
    result=execute(a.workspace,a.cache,a.census,a.triage,a.triage_sha,plan,a.out) if a.execute else plan
    print(json.dumps({k:v for k,v in result.items() if k not in ('tasks','holds','regions')},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
