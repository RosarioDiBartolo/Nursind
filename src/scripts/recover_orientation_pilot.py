"""Run four exact sealed orientation-bound ROIs locally; default is preflight."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.orientation_recovery import build, execute
from core.workspace.geometry_recovery import need, verify, write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','cache','census','triage','selection','old-batch','out'):
        p.add_argument('--'+name,required=True,type=Path)
    for name in ('cache','census','triage','selection','old'):
        p.add_argument('--'+name+'-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--execute',action='store_true')
    a=p.parse_args(argv)
    need('diagnostics' in a.out.resolve().parts,'orientation_output_scope')
    plan=build(a.workspace,a.cache,a.cache_sha,a.census,a.census_sha,a.triage,a.triage_sha,a.selection,a.selection_sha,a.old_batch,a.old_sha,a.revision)
    # Per-revision immutable plans and stable region checkpoints.
    for path in a.out.glob('plan-*.json'):
        previous=verify(json.loads(path.read_bytes()))
        need(previous['selection_sha256']==plan['selection_sha256'] and previous['historical_batch_sha256']==plan['historical_batch_sha256'] and previous['policy']==plan['policy'],'orientation_output_scope_changed')
        old={r['task']['task_id']:r for r in previous['records']}
        need(all(old.get(r['task']['task_id'])==r for r in plan['records']),'orientation_rebind_task_changed')
    path=a.out/f"plan-{a.revision}.json"
    if path.exists():need(verify(json.loads(path.read_bytes()))==plan,'orientation_plan_changed')
    else:write(path,plan)
    report=execute(a.workspace,plan,a.out) if a.execute else {'queued':len(plan['records']),'holds':plan['holds'],'plan_sha256':plan['checksum'],'publication':'none'}
    print(json.dumps(report,ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
