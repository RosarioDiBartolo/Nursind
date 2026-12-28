"""Discover changed weekday calendars on source-proven scans; never publish LIVE."""
import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.workspace.weekday_selective_replay import run

logger=logging.getLogger(__name__)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','journal','census','archive','output'):
        p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--limit',type=int)
    p.add_argument('--previous-ref',default='23e25c2^')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    args=p.parse_args(argv);setup_logging(args.verbose)
    try:
        result=run(args.workspace,args.journal,args.census,args.archive,args.output,
                   previous_ref=args.previous_ref,limit=args.limit)
    except Exception as exc:
        reason=str(exc) if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() else type(exc).__name__
        logger.error('Weekday replay | failed=%s',reason);logger.debug('Failure detail',exc_info=True)
        print(json.dumps(dict(status='FAILED',error=reason)) if args.json else f'FAILED: {reason}; consultare la diagnostica su stderr.')
        return 1
    c=result['counts']
    print(json.dumps(result) if args.json else
          f"{result['status']}: pagine={c['selected_pages']}, candidate={c['candidate_pages']}, protette/HOLD={c['protected_or_held_readings']}, pending={c.get('pending_documents',0)}. Report: {args.output/'summary.json'}")
    return 0 if result['status']=='COMPLETE' else 2


if __name__=='__main__':raise SystemExit(main())
