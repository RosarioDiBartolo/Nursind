"""Export review packages and validate or ingest integrations for parser gaps."""
import argparse
import csv
import json
from pathlib import Path
import sys

from _bootstrap import bootstrap

bootstrap()
from core.drive.io_json import write_json
from core.drive.logging_utils import setup_logging
from core.integration.service import snapshot, submit
from core.integration.reporting import write_report


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    ops = cli.add_subparsers(dest="action", required=True)
    for name in ("export", "validate", "ingest"):
        cmd = ops.add_parser(name)
        cmd.add_argument("--artifacts", type=Path, default=Path("artifacts"), help="Radice artefatti del lotto")
        if name == "export":
            cmd.add_argument("--out", type=Path, help="File JSON (default: stdout)")
        else:
            cmd.add_argument("csv", type=Path)
            cmd.add_argument("--strict", action="store_true", help="Rifiuta tutto il CSV se una proposta non è valida")
            cmd.add_argument("--report-dir", type=Path, help="Cartella report (default: <csv>.report)")
    create = ops.add_parser("create-review", help="Prepara pagine PDF e contesto per l'agente")
    create.add_argument("--run", type=Path, required=True)
    create.add_argument("--lot", help="Lotto relativo alla run")
    create.add_argument("--limit", type=int, help="Numero massimo di pagine esportate")
    create.add_argument("--out", type=Path, help="Directory review persistente (default: <run>/reviews)")
    create.add_argument("--page", action="append", default=[], help="page_ref esatto; ripetibile, richiede --lot")
    add = ops.add_parser("add-page", help="Aggiungi pagine a una review senza toccare i CSV")
    add.add_argument("--review", type=Path, required=True)
    add.add_argument("--lot", required=True)
    add.add_argument("--page", action="append", required=True, help="page_ref esatto; ripetibile")
    for command in (create, add):
        command.add_argument("--verbose", action="store_true", help="Logging di debug")
    args = cli.parse_args(argv)
    try:
        if args.action in {"create-review", "add-page"}:
            setup_logging(args.verbose)
            from core.integration.review import add_pages, create_review

            if args.action == "create-review":
                result = create_review(args.run, lot=args.lot, limit=args.limit,
                                       out=args.out, refs=args.page)
            else:
                result = add_pages(args.review, lot=args.lot, refs=args.page)
            print(json.dumps(result, ensure_ascii=True))
        elif args.action == "export":
            result = snapshot(args.artifacts)
            if args.out:
                if args.out.resolve().is_relative_to(args.artifacts.resolve()):
                    raise ValueError("Scegliere una destinazione esterna agli artefatti")
                write_json(str(args.out), result)
            else:
                print(json.dumps(result, ensure_ascii=True))
        else:
            folder = args.report_dir or args.csv.with_suffix(".report")
            if folder.resolve().is_relative_to(args.artifacts.resolve()):
                raise ValueError("Scegliere una destinazione report esterna agli artefatti")
            if args.csv.resolve() in {(folder / name).resolve() for name in
                                     ("accepted.csv", "rejected.csv", "skipped.csv", "report.json")}:
                raise ValueError("Il report non può sovrascrivere il CSV di input")
            folder.mkdir(parents=True, exist_ok=True)
            result = submit(args.artifacts, args.csv, ingest=args.action == "ingest", strict=args.strict)
            write_report(folder, result)
            print(json.dumps({**result, "report_dir": str(folder)}, ensure_ascii=True))
            if result["blocked"]:
                reasons = "; ".join(r["reason"] for r in result["results"]
                                    if r["code"] not in {"ACCEPTED", "DUPLICATE", "REDUNDANT"})
                print(reasons, file=sys.stderr)
                return 1
    except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
        cli.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())

