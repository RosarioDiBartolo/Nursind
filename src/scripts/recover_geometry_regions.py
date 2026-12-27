"""Prepare or execute bounded local expected-punch geometry ROI recovery."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest
from core.workspace.geometry_recovery import build,execute,write,need


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',required=True,type=Path)
    p.add_argument('--cache',required=True,type=Path)
    p.add_argument('--cache-sha',required=True)
    p.add_argument('--census',required=True,type=Path)
    p.add_argument('--census-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--lot',action='append',default=[])
    p.add_argument('--ref',action='append',default=[])
    p.add_argument('--execute',action='store_true',help='Opt in to bounded local OCR; never publishes')
    p.add_argument('--max-reads',type=int,default=10)
    p.add_argument('--max-historical',type=int,default=40)
    p.add_argument('--history-root',action='append',type=Path,default=[])
    args=p.parse_args(argv)
    need(file_digest(args.cache)==args.cache_sha and file_digest(args.census)==args.census_sha,'input_seal_mismatch')
    out=args.out.resolve()
    # Keep outputs in explicitly diagnostic scope; never a source or production artifact directory.
    need('diagnostics' in out.parts,'output_must_be_diagnostics')
    planned=build(args.workspace,args.cache,args.census,args.revision,lots=args.lot,refs=args.ref)
    path=out/'plan.json'
    if path.exists():need(json.loads(path.read_bytes())==planned,'different_plan_use_new_output')
    else:write(path,planned)
    need(file_digest(args.cache)==args.cache_sha and file_digest(args.census)==args.census_sha,'input_seal_changed')
    result=execute(args.workspace,args.cache,args.census,planned,out,max_reads=args.max_reads,max_historical=args.max_historical,
                   history_paths=args.history_root) if args.execute else planned
    print(json.dumps({k:v for k,v in result.items() if k not in ('tasks','regions')},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
