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
            cmd.add_argument("csv", type=Path, nargs="?")
            cmd.add_argument("--review", type=Path, help="Workspace review con manifest")
            cmd.add_argument("--lot", help="Seleziona un lotto del workspace")
            cmd.add_argument("--origin", choices=("ai_integration", "manual_integration"), default="ai_integration")
            cmd.add_argument("--strict", action="store_true", help="Rifiuta tutto il CSV se una proposta non è valida")
            cmd.add_argument("--report-dir", type=Path, help="Cartella report (default: <csv>.report)")
    create = ops.add_parser("create-review", help="Prepara pagine PDF e contesto per l'agente")
    create.add_argument("--require-semantic",action="store_true",help="Require current Parsed Documents")
    create.add_argument("--run", type=Path, required=True)
    create.add_argument("--lot", help="Lotto relativo alla run")
    create.add_argument("--limit", type=int, help="Numero massimo di pagine esportate")
    create.add_argument("--out", type=Path, help="Directory review persistente (default: <run>/reviews)")
    create.add_argument("--page", action="append", default=[], help="page_ref esatto; ripetibile, richiede --lot")
    add = ops.add_parser("add-page", help="Aggiungi pagine a una review senza toccare i CSV")
    add.add_argument("--review", type=Path, required=True)
    add.add_argument("--lot", required=True)
    add.add_argument("--page", action="append", required=True, help="page_ref esatto; ripetibile")
    for command in (create, add, *[ops.choices[name] for name in ("export", "validate", "ingest")]):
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
    if args.action in {"create-review", "add-page"}:
        from core.integration.review import add_pages, create_review

        if args.action == "create-review":
            result = create_review(args.run, lot=args.lot, limit=args.limit,
                                   out=args.out, refs=args.page, require_semantic=args.require_semantic)
        else:
            result = add_pages(args.review, lot=args.lot, refs=args.page)
        progress.finish(status="partial" if result["errors"] else None, details=f"aggiunte={result['added']} | saltate={result['skipped']} | errori={len(result['errors'])} | output={result['review']}")
        print_result(result, f"{args.action} | aggiunte={result['added']} | saltate={result['skipped']}"
                     f" | errori={len(result['errors'])} | pagine={result['total_pages']}"
                     f" | manifest={Path(result['review']) / 'manifest.json'}", full_json=args.json)
    elif args.action == "export":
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
        if args.review is not None:
            if args.csv is not None or args.artifacts != Path("artifacts"):
                raise ValueError("--review non può essere combinato con CSV o --artifacts")
            from core.integration.workspace import submit_workspace
            result = submit_workspace(args.review, lot=args.lot, ingest=args.action == "ingest",
                                      strict=args.strict, origin=args.origin, report_dir=args.report_dir)
            print_result(result, f"{args.action} | lotti={len(result['lots'])} | totale={result['total']} | persistite={result['persisted']} | rifiutate={result['rejected']} | errori={len(result['errors'])} | report={result['report_dir']}", full_json=args.json)
            failed = bool(result["errors"] or result["blocked"])
            progress.finish(status="failed" if failed else "partial" if result["rejected"] else "success")
            return int(failed)
        if args.csv is None or args.lot is not None:
            raise ValueError("Specificare un CSV oppure --review [--lot]")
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

