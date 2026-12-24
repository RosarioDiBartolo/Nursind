"""Plan/activate the explicit Workspace block catalog without modifying existing data."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.drive.fs_utils import atomic_output
from core.workspace.block_catalog_migration import plan,apply


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--apply-plan',type=Path)
    p.add_argument('--manifest-backup',type=Path,help='Publish explicit block manifests and activate; retain originals here')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(a.verbose)
    if a.out.resolve().is_relative_to(a.runs.resolve()):p.error('Keep migration report outside operational runs')
    if a.manifest_backup:
        if not a.apply_plan:p.error('--manifest-backup requires --apply-plan')
        from core.workspace.block_manifest_publication import publish_and_activate
        result=publish_and_activate(a.runs,json.loads(a.apply_plan.read_text('utf-8-sig')),a.manifest_backup)
    else:
        result=apply(a.runs,json.loads(a.apply_plan.read_text('utf-8-sig'))) if a.apply_plan else plan(a.runs)
    with atomic_output(a.out,encoding='utf-8') as stream:json.dump(result,stream,ensure_ascii=True,indent=2)
    print(json.dumps(result) if a.json else f"Catalog | declared={result['counts']['declared']} managed={result['counts']['managed']} problems={result['counts']['problems']} | output={a.out}")
    return 2 if result['problems'] else 0


if __name__=='__main__':raise SystemExit(main())
