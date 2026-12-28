"""Aggregate a completed, pinned attendance journal without replay or LIVE writes."""
import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.workspace.attendance_discovery_summary import aggregate

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('workspace','journal','output'):
        parser.add_argument('--'+name, type=Path, required=True)
    parser.add_argument('--revision', type=int, required=True)
    parser.add_argument('--policy', required=True)
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        report,path = aggregate(args.workspace,args.journal,args.output,
                                expected_revision=args.revision,expected_policy=args.policy)
    except Exception as exc:
        logger.error('Attendance aggregate | failed | %s',type(exc).__name__)
        logger.debug('Aggregate failure details',exc_info=True)
        print(json.dumps(dict(status='FAILED',error=type(exc).__name__)) if args.json else
              'FAILED: aggregato non pubblicato; consultare la diagnostica su stderr.')
        return 1
    if args.json:
        print(json.dumps(dict(report,report_path=str(path)),ensure_ascii=False))
    else:
        c=report['counts']
        print(f"{report['status']}: {c['pages']} pagine, {report['groups']} gruppi, {c['protected']} protette, "
              f"{c['operational_flag_true']} con flag operativo verificato. Report: {path}; dettagli: {report['drilldown_path']}")
    return 0 if report['status']=='COMPLETE' else 2


if __name__ == '__main__':
    raise SystemExit(main())
