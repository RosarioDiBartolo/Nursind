"""Export review packages and validate or ingest integrations for parser gaps."""
import argparse
import csv
from pathlib import Path
import sys

from _bootstrap import bootstrap

bootstrap()
from core.drive.io_json import write_json
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_json_option, print_result
from core.integration.service import snapshot, submit
from core.integration.reporting import write_report


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    ops = cli.add_subparsers(dest="action", required=True)
    for name in ("export", "validate", "ingest"):
        cmd = ops.add_parser(name)
        cmd.add_argument("--artifacts", type=Path, default=Path("artifacts"), help="Radice artefatti del lotto")
        if name == "export":
            cmd.add_argument("--out", type=Path, help="File JSON (default: <artifacts>.integration-export.json; --json: stdout)")
        else:
            cmd.add_argument("csv", type=Path)
            cmd.add_argument("--origin", choices=("ai_integration", "manual_integration"), default="ai_integration")
            cmd.add_argument("--strict", action="store_true", help="Rifiuta tutto il CSV se una proposta non è valida")
            cmd.add_argument("--report-dir", type=Path, help="Cartella report (default: <csv>.report)")
    for command in ops.choices.values():
        command.add_argument("--verbose", action="store_true", help="Logging di debug")
        add_json_option(command)
    args = cli.parse_args(argv)
    setup_logging(args.verbose)
    try:
        with progress_operation(f"Integration | {args.action}") as progress:
            return _execute(args, progress)
    except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
        cli.exit(1, f"{exc}\n")


def _execute(args, progress):
    if args.action == "export":
        result = snapshot(args.artifacts)
        output = args.out
        if output is None and not args.json:
            root = args.artifacts.resolve()
            output = root.parent / (root.name + ".integration-export.json")
        if output is not None:
            if output.resolve().is_relative_to(args.artifacts.resolve()):
                raise ValueError("Scegliere una destinazione esterna agli artefatti")
            write_json(str(output), result)
        progress.finish(details=f"pagine={len(result['pages'])} | output={output or 'stdout'}")
        print_result(result, f"export | pagine={len(result['pages'])} | output={output}",
                     full_json=args.json)
    else:
        folder = args.report_dir or args.csv.with_suffix(".report")
        if folder.resolve().is_relative_to(args.artifacts.resolve()):
            raise ValueError("Scegliere una destinazione report esterna agli artefatti")
        if args.csv.resolve() in {(folder / name).resolve() for name in
                                 ("accepted.csv", "rejected.csv", "skipped.csv", "report.json")}:
            raise ValueError("Il report non può sovrascrivere il CSV di input")
        folder.mkdir(parents=True, exist_ok=True)
        result = submit(args.artifacts, args.csv, ingest=args.action == "ingest", strict=args.strict, origin=args.origin)
        write_report(folder, result)
        print_result({**result, "report_dir": str(folder)},
                     f"{args.action} | totale={result['total']} | accettate={result['accepted']}"
                     f" | rifiutate={result['rejected']} | persistite={result['persisted']}"
                     f" | report={folder / 'report.json'}", full_json=args.json)
        progress.finish(status="failed" if result["blocked"] else "partial" if result["rejected"] else None, details=f"totale={result['total']} | accettate={result['accepted']} | rifiutate={result['rejected']} | persistite={result['persisted']} | output={folder}")
        if result["blocked"]:
            print(f"Batch strict bloccato: consultare {folder / 'report.json'}", file=sys.stderr)
            return 1


if __name__ == "__main__":
    sys.exit(main())

