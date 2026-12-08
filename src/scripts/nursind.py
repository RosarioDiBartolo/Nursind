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
            count = submit(args.artifacts, args.csv, ingest=args.action == "ingest")
            print(json.dumps({"action": args.action, "rows": count}))
    except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
        cli.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())

