"""Campionamento diagnostico ripetibile su Effective, senza scritture nel Workspace."""

import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.workspace.review_cycle.run import outcome, run

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, default=Path("runs/.workspace.sqlite"))
    parser.add_argument("--output", type=Path, required=True, help="Nuovo report JSON")
    parser.add_argument("--previous", type=Path, help="Report del ciclo precedente")
    parser.add_argument(
        "--replay",
        action="store_true",
        help="Confronta le regole sulle pagine ancora aperte e invariate",
    )
    parser.add_argument("--labels", type=Path, help="Riscontri visivi locali per il replay")
    parser.add_argument("--per-document", type=int, default=2)
    parser.add_argument("--medium", type=Path, help="Archivio locale delle letture Medium")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        report = run(
            args.workspace,
            args.output,
            medium=args.medium,
            previous=args.previous,
            quota=args.per_document,
            replay=args.replay,
            labels=args.labels,
        )
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        logger.error(
            "Review | fallita (%s) | verificare input e percorso del nuovo report", type(exc).__name__
        )
        return 1
    print(json.dumps(report) if args.json else outcome(report, args.output))
    return int(report["status"] != "success")


if __name__ == "__main__":
    raise SystemExit(main())
