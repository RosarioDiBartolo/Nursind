"""Operator-only direct CSV export, validation and ingest."""
from pathlib import Path
import sys

from core.drive.io_json import write_json
from core.integration.review import select_lots
from core.integration.service import snapshot, submit
from core.integration.workspace_review import managed_selections
from core.integration.workspace_review_cli import add_selection_options
from core.integration.workspace_review_context import workspace_snapshot
from core.integration.reporting import write_report
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_scope, add_json_option, print_result


def add_manual_commands(ops):
    for name in ("export", "validate", "ingest"):
        cmd = ops.add_parser(name)
        add_scope(cmd, require_lot=True)
        if name == "export":
            cmd.add_argument("--out", type=Path, help="File JSON di destinazione")
            add_selection_options(cmd)
        else:
            cmd.add_argument("csv", type=Path, help="CSV integrazioni o JSON nursind.observations.v1")
            cmd.add_argument("--origin", choices=("ai_integration", "manual_integration"), default="ai_integration")
            cmd.add_argument("--strict", action="store_true", help="Rifiuta tutto il CSV se una proposta non è valida")
            cmd.add_argument("--report-dir", type=Path)
        cmd.add_argument("--verbose", action="store_true")
        add_json_option(cmd)


def execute_manual(args):
    with progress_operation(f"Integration | {args.action} | {args.lot}") as progress:
        (name, root), = select_lots(args.run, args.lot).items()
        return _execute(args, progress, name, root) or 0


def _execute(args, progress, name, root):
    if args.action == "export":
        selections = managed_selections({name: root}, expected=args.expected, refs=args.page, criteria=args.selection)
        selection = selections.get(name)
        result = workspace_snapshot(selection)[0] if selection else snapshot(root)
        if selection is None and args.page:
            result['pages'] = [view for view in result['pages'] if view['page']['page_ref'] in args.page]
        output = args.out
        if output is None and not args.json:
            output = root.parent / (root.name + ".integration-export.json")
        if output is not None:
            if output.resolve().is_relative_to(root.resolve()):
                raise ValueError("Scegliere una destinazione esterna agli artefatti")
            if selection and output.resolve() == selection.workspace.path:
                raise ValueError("L'export richiede un percorso distinto dal Workspace")
            write_json(str(output), result)
        progress.finish(details=f"pagine={len(result['pages'])} | output={output or 'stdout'}")
        print_result(result, f"export | pagine={len(result['pages'])} | output={output}",
                     full_json=args.json)
    else:
        folder = args.report_dir or args.csv.with_suffix(".report")
        if folder.resolve().is_relative_to(root.resolve()):
            raise ValueError("Scegliere una destinazione report esterna agli artefatti")
        if args.csv.resolve() in {(folder / name).resolve() for name in
                                 ("accepted.csv", "rejected.csv", "skipped.csv", "report.json",
                                  "accepted.json", "rejected.json", "skipped.json")}:
            raise ValueError("Il report non può sovrascrivere il CSV di input")
        folder.mkdir(parents=True, exist_ok=True)
        result = submit(root, args.csv, ingest=args.action == "ingest", strict=args.strict, origin=args.origin)
        write_report(folder, result, observation_batch=args.csv.suffix.lower() == '.json')
        print_result({**result, "report_dir": str(folder)},
                     f"{args.action} | totale={result['total']} | accettate={result['accepted']}"
                     f" | rifiutate={result['rejected']} | persistite={result['persisted']}"
                     f" | report={folder / 'report.json'}", full_json=args.json)
        progress.finish(status="failed" if result["blocked"] else "partial" if result["rejected"] else None, details=f"totale={result['total']} | accettate={result['accepted']} | rifiutate={result['rejected']} | persistite={result['persisted']} | output={folder}")
        if result["blocked"]:
            print(f"Batch strict bloccato: consultare {folder / 'report.json'}", file=sys.stderr)
            return 1

