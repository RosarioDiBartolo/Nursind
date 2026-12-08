"""CLI for reviewing and filling parser gaps in one lot."""
import argparse
import csv
import json
from pathlib import Path
import sys

from _bootstrap import bootstrap

bootstrap()
from core.drive.io_json import write_json
from core.integration.service import snapshot, submit
from core.integration.reporting import write_report


def main(argv=None):
    cli = argparse.ArgumentParser(prog="nursind")
    groups = cli.add_subparsers(required=True)
    ops = groups.add_parser("integration").add_subparsers(dest="action", required=True)
    for name in ("export", "validate", "ingest"):
        cmd = ops.add_parser(name)
        cmd.add_argument("--artifacts", type=Path, default=Path("artifacts"), help="Radice artefatti del lotto")
        if name == "export":
            cmd.add_argument("--out", type=Path, help="File JSON (default: stdout)")
        else:
            cmd.add_argument("csv", type=Path)
            cmd.add_argument("--strict", action="store_true", help="Rifiuta tutto il CSV se una proposta non è valida")
            cmd.add_argument("--report-dir", type=Path, help="Cartella report (default: <csv>.report)")
    args = cli.parse_args(argv)
    try:
        if args.action == "export":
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

