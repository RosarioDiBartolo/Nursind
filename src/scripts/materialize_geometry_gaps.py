"""Generate a fresh immutable geometry diagnostic cache from a sealed JSONL census."""
import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest
from core.workspace.expected_punch_gaps import generate, refresh


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',type=Path,required=True)
    p.add_argument('--revision',type=int,required=True)
    group=p.add_mutually_exclusive_group(required=True)
    group.add_argument('--census',type=Path)
    group.add_argument('--refresh-from',type=Path)
    p.add_argument('--sha256',required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument("--visual-ledger",type=Path)
    p.add_argument("--visual-ledger-sha")
    args=p.parse_args()
    source=args.census or args.refresh_from
    if file_digest(source)!=args.sha256:
        raise ValueError('census seal mismatch')
    kwargs=dict(visual_ledger=args.visual_ledger,visual_sha=args.visual_ledger_sha)
    if args.refresh_from:
        result=refresh(args.workspace,args.refresh_from,args.out,args.revision,**kwargs)
    elif args.census.suffix=='.sqlite':
        with closing(sqlite3.connect(args.census.resolve().as_uri()+'?mode=ro',uri=True)) as census:
            identity=json.loads(census.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
            if identity['revision']!=args.revision:raise ValueError('stale census revision')
            if census.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('census integrity failed')
            result=generate(args.workspace,args.out,args.revision,(json.loads(row[0]) for row in census.execute('SELECT record FROM page_results ORDER BY lot,ref')),**kwargs)
    else:
        with args.census.open(encoding='utf-8') as stream:
            result=generate(args.workspace,args.out,args.revision,(json.loads(line) for line in stream if line.strip()),**kwargs)
    if file_digest(source)!=args.sha256:
        raise ValueError('census changed during materialization')
    print(json.dumps(result))


if __name__=='__main__':
    main()
