"""Reconcile and validate the Explorer page-state projection in a SQLite clone."""
import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap

bootstrap()

from core.drive.logging_utils import setup_logging
from core.workspace.geometry_page_state import reconcile_geometry_shadow
from core.workspace.page_state_migration import reconcile_shadow

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shadow", required=True, type=Path)
    parser.add_argument("--revision", required=True, type=int)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--history-ledger", type=Path)
    mode.add_argument("--geometry-identity", help="Identità della cache geometrica accanto alla copia v2")
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.report.resolve() in (args.shadow.resolve(), args.history_ledger and args.history_ledger.resolve()):
            raise ValueError("Report must have a separate path")
        if args.report.suffix.lower() != ".json":
            raise ValueError("Report must be a JSON file")
        if args.geometry_identity is not None:
            report = reconcile_geometry_shadow(args.shadow, args.revision, args.geometry_identity, args.report)
        else:
            report = reconcile_shadow(args.shadow, args.revision,
                                      json.loads(args.history_ledger.read_bytes()), args.report)
    except Exception as error:
        logger.error("Riconciliazione fallita | rev=%s | shadow=%s | %s",
                     args.revision, args.shadow, error, exc_info=args.verbose)
        return 1
    print(json.dumps(report, ensure_ascii=False) if args.json else
          f"Riconciliate {report['rows']} righe della proiezione | report {args.report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
