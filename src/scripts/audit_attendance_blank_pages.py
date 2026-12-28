"""Inspect at most 105 census no-text/no-image pages without OCR; preserve HOLD."""
import argparse
import json
import logging
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.workspace.attendance_blank_audit import audit

logger=logging.getLogger(__name__)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('journal','sources','visual','output'):
        parser.add_argument('--'+name,type=Path,required=True)
    parser.add_argument('--revision',type=int,required=True)
    parser.add_argument('--policy',required=True)
    parser.add_argument('--verbose',action='store_true')
    parser.add_argument('--json',action='store_true')
    args=parser.parse_args(argv);setup_logging(args.verbose)
    try:
        report,path=audit(args.journal,args.sources,args.visual,args.output,expected_revision=args.revision,expected_policy=args.policy)
    except Exception as exc:
        logger.error('Attendance physical audit | failed | %s',type(exc).__name__)
        logger.debug('Audit failure details',exc_info=True)
        print(json.dumps(dict(status='FAILED',error=type(exc).__name__)) if args.json else 'FAILED: audit non pubblicato; vedere stderr.')
        return 1
    if args.json:print(json.dumps(dict(report,report_path=str(path)),ensure_ascii=False))
    else:
        c=report['counts']
        print(f"{report['status']}: {c['selected']} pagine HOLD, {c['rendered']} render, {c['reused']} riusi, {c['failed']} errori. Report: {path}")
    return 2 if report['status']=='PARTIAL' else 0


if __name__=='__main__':
    raise SystemExit(main())
