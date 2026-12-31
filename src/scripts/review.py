"""Prepare/receive one Colab package; existing review batches and operator operations."""
import argparse
import csv
import sys
from pathlib import Path
from zipfile import BadZipFile

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.integration.distributed import collect, generate, status
from core.integration.manual_cli import add_manual_commands, execute_manual
from core.integration.observation_cli import add_observation_commands, execute_observation_command
from core.integration.simple_review_cli import add_simple_commands, execute_simple
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_scope, add_json_option, print_result
from core.integration.workspace_review import preview_review, preview_run
from core.integration.workspace_review_cli import add_selection_options
from core.workspace.store import Workspace


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    ops = cli.add_subparsers(dest="action", required=True)
    preview = ops.add_parser("preview", help="Anteprima dei candidati AI da Workspace")
    source = preview.add_mutually_exclusive_group(required=True)
    source.add_argument("--db", type=Path)
    source.add_argument("--run", type=Path)
    preview.add_argument("--lot", nargs="+", help="ID dei lotti Workspace o nomi relativi alla run")
    add_selection_options(preview, allow_ready=True)
    preview.add_argument("--verbose", action="store_true")
    add_json_option(preview)
    for name in ("generate", "status", "collect"):
        cmd = ops.add_parser(name)
        add_scope(cmd)
        cmd.add_argument("--verbose", action="store_true")
        add_json_option(cmd)
        if name == "generate":
            cmd.add_argument("--legacy-csv",action="store_true",help="Pacchetto CSV storico per agenti contestuali")
            cmd.add_argument("--max-pages", type=int, default=30)
            cmd.add_argument("--budget", type=int, default=30)
            cmd.add_argument("--limit", type=int)
            add_selection_options(cmd)
        elif name == "collect":
            cmd.add_argument("--strict", action="store_true")
            cmd.add_argument("--validate-only", action="store_true")
    add_manual_commands(ops)
    add_observation_commands(ops)
    add_simple_commands(ops)
    args = cli.parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.action in {'preview', 'prepare'} and args.selection.get('ready') and not args.lot:
            raise ValueError('--ready richiede un solo --lot esplicito')
        if args.action in {'prepare','receive','apply'}:
            return execute_simple(args)
        if args.action in {'adapt','revise'}:
            return execute_observation_command(args)
        if args.action in {"export", "validate", "ingest"}:
            return execute_manual(args)
        if args.action == "preview":
            if args.db and not args.lot:
                raise ValueError("--db richiede --lot")
            result = (preview_review(Workspace(args.db), args.lot, expected=args.expected, refs=args.page,
                                     **args.selection)
                      if args.db else preview_run(args.run, args.lot, expected=args.expected, refs=args.page,
                                                  criteria=args.selection))
            message = (f"preview | revisione={result['revision']} | lotti={len(result['lots'])} "
                       f"| candidati={result['candidates']} | duplicati certi={result['known_duplicates']} "
                       f"| identità mancanti={result['unverified']} | assegnate={result['assigned']}"
                       f" | sorgente={args.db or args.run}")
            failed = False
        elif args.action == "generate":
            options = dict(max_pages=args.max_pages, budget=args.budget, observations=not args.legacy_csv)
            result = generate(args.run, lot=args.lot, limit=args.limit, refs=args.page, expected=args.expected,
                              criteria=args.selection, **options)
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
            message = "status | " + " | ".join(f"{k}={v}" for k, v in result["counts"].items()) + f" | root={result['root']}"
            failed = False
        print_result(result, message, full_json=args.json)
        return int(failed)
    except (ValueError, KeyError, OSError, RuntimeError, csv.Error, BadZipFile) as exc:
        cli.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
