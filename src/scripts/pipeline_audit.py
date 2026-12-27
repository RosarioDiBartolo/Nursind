"""Pipeline Audit & Evaluation: read-only gold findings and global proposals."""
from pathlib import Path
import argparse
import json
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline_audit.service import audit


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'))
    p.add_argument('--revision',type=int,required=True)
    p.add_argument('--dataset',nargs=3,action='append',type=Path,required=True,
                   metavar=('MANIFEST','BASELINE','GOLD'))
    p.add_argument('--visual',type=Path,action='append',default=[])
    p.add_argument('--replay',type=Path,action='append',default=[])
    p.add_argument('--obligations',type=Path)
    p.add_argument('--geometry',type=Path)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--scope',choices=('gold','global'),default='gold')
    p.add_argument('--block',choices=('Blocco 1','Blocco 2-input'))
    p.add_argument('--limit',type=int);p.add_argument('--allow-partial',action='store_true')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args()
    if a.limit is not None and a.limit<=0:p.error('--limit must be positive')
    if a.block and a.scope!='global':p.error('--block requires global scope')
    setup_logging(verbose=a.verbose)
    r=audit(a.workspace,a.out,a.revision,a.dataset,a.visual,a.replay,a.obligations,a.geometry,
            scope=a.scope,limit=a.limit,allow_partial=a.allow_partial,block=a.block)
    print(json.dumps(r,ensure_ascii=False) if a.json else
          f"Audit {r['scope']} | {r['coverage']['audited_pages']}/{r['coverage']['workspace_pages']} pages; "
          f"{r['coverage']['gold_audited']} gold | {r['counts']} | {a.out.parent/'audit-report.json'}")
    return 2 if r['counts'].get('HOLD_INPUT') else 0


if __name__=='__main__':raise SystemExit(main())
