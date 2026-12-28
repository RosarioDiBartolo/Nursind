"""Materialize one documentary period proposal, preserving Effective and reviews."""
import argparse
import json
import logging
import sqlite3
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.workspace.attendance_period_preview import build

logger=logging.getLogger(__name__)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,required=True)
    parser.add_argument('--lot',required=True)
    parser.add_argument('--ref',required=True)
    parser.add_argument('--json',action='store_true')
    parser.add_argument('--verbose',action='store_true')
    args=parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        result,path=build(args.workspace,args.lot,args.ref)
    except (ValueError,OSError,sqlite3.Error) as exc:
        logger.error('Attendance period preview | failed | %s',type(exc).__name__)
        print(json.dumps(dict(status='FAILED')) if args.json else 'Anteprima non prodotta; consultare la diagnostica.')
        return 1
    print(json.dumps(dict(result,report_path=str(path)),ensure_ascii=False) if args.json else
          f'{result["status"]}: {result["added"]} aggiunte, {result["removed"]} rimosse; {result["admission"]}. Report: {path}')
    return 0 if result['status']=='CANDIDATE' else 2


if __name__=='__main__':
    raise SystemExit(main())
