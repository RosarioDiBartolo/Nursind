"""Explicit additive D9 document-scoped admission from an independently sealed bundle."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.io_json import load_json
from core.workspace.scoped_parser import promote_scoped, recover_scoped


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('lot',type=Path,help='Exact artifacts directory')
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--bundle',type=Path,help='JSON {request, candidates: {document_id: path}}')
    modes.add_argument('--recover',action='store_true',help='Repair only an interrupted scoped publication pointer')
    args=parser.parse_args(argv)
    if args.recover:
        info=recover_scoped(args.lot)
    else:
        bundle=load_json(str(args.bundle)); base=args.bundle.resolve().parent
        candidates={key:load_json(str(base/path)) for key,path in bundle['candidates'].items()}
        request=bundle['request']
        from core.workspace.protected_scoped_parser import SCHEMA as PROTECTED_SCHEMA, promote_protected_scoped
        info=(promote_protected_scoped(args.lot,request,candidates) if request.get('schema')==PROTECTED_SCHEMA
              else promote_scoped(args.lot,request,candidates))
    print(json.dumps({'generation':info['generation'],'scoped_documents':len(info.get('scoped_parser',{}).get('documents',{}))}))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
