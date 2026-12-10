"""Generate, distribute and collect independent review batches."""
import argparse
import csv
import sys
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.integration.distributed import collect, generate, status
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_json_option, print_result


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    ops = cli.add_subparsers(dest="action", required=True)
    for name in ("generate", "status", "collect"):
        cmd = ops.add_parser(name)
        cmd.add_argument("--run", type=Path, required=True)
        cmd.add_argument("--lot")
        cmd.add_argument("--verbose", action="store_true")
        add_json_option(cmd)
        if name == "generate":
            cmd.add_argument("--max-pages", type=int, default=30)
            cmd.add_argument("--budget", type=int, default=30)
            cmd.add_argument("--limit", type=int)
            cmd.add_argument("--page", action="append", default=[])
        elif name == "collect":
            cmd.add_argument("--strict", action="store_true")
            cmd.add_argument("--validate-only", action="store_true")
    args = cli.parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.action == "generate":
            options = dict(max_pages=args.max_pages, budget=args.budget)
            result = generate(args.run, lot=args.lot, limit=args.limit, refs=args.page, **options)
            message = (f"{args.action} | batch={result['added']} | pagine={result['pages']} "
                       f"| errori export={len(result.get('export_errors', []))} | root={result['root']}")
            failed = bool(result.get("export_errors"))
        elif args.action == "collect":
            result = collect(args.run, lot=args.lot, ingest=not args.validate_only, strict=args.strict)
            message = (f"collect | totale={result['total']} | persistite={result['persisted']} "
                       f"| rifiutate={result['rejected']} | già elaborate={result['skipped']} "
                       f"| errori={len(result['errors'])}")
            failed = bool(result["errors"])
        else:
            with progress_operation(f"Review Status | {args.run} | {args.lot or 'tutti'}"):
                result = status(args.run, lot=args.lot)
            message = "status | " + " | ".join(f"{k}={v}" for k, v in result["counts"].items())
            failed = False
        print_result(result, message, full_json=args.json)
        if args.action == "status" and not args.json:
            for batch in result["batches"]:
                print(f"{batch['name']} | {batch['state']} | pagine={batch['pages']}")
        return int(failed)
    except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
        cli.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
