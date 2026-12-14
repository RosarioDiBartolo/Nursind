"""Unisce i lotti di origine e ricrea una cartella di consegna per gruppo."""

import argparse
from pathlib import Path
from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.consegna.plan import discover, prerequisites
from core.tools.consegna.service import build
from core.tools.consegna.lacune import regenerate
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_json_option, print_result

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--run", type=Path, help="Blocco con artefatti semantici")
    scope.add_argument("--blocco", type=Path, help="Modalità legacy; preferire --run")
    parser.add_argument(
        "--destinazione", default="Consegna", help="Nome della nuova cartella nel blocco"
    )
    parser.add_argument("--workers", type=int, default=3)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--verifica', action='store_true', help='Mostra gruppi, criteri e artefatti mancanti senza scrivere file')
    modes.add_argument("--solo-lacune", action="store_true",
                        help="Aggiorna solo lacune CSV/PDF (Effective attivo in modalità semantica)")
    parser.add_argument("--semantic-v2", action="store_true", help="Usa esclusivamente gli eventi effettivi filtrati v2")
    parser.add_argument("--verbose", action="store_true")
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    if args.workers < 1:
        parser.error("--workers deve essere positivo")
    base = (args.run or args.blocco).resolve()
    semantic = args.run is not None or args.semantic_v2
    target = (base / args.destinazione).resolve()
    if target.parent != base:
        parser.error("La destinazione deve essere una cartella direttamente sotto il blocco.")
    try:
        with progress_operation(f"Consegna | {base.name}") as progress:
            if args.verifica:
                groups = discover(base)
                issues = prerequisites(groups, semantic=semantic)
                result = dict(groups=[dict(name=g.name, lots=len(g.roots), rule=g.rule)
                                      for g in groups], issues=issues, semantic=semantic)
                progress.finish(status="failed" if issues else "success",
                                details=f"gruppi={len(groups)} | problemi={len(issues)}")
                if not args.json:
                    for group in groups:
                        print(f"{group.name}: {len(group.roots)} lotti, criterio {group.rule}")
                print_result(result, f"gruppi={len(groups)} | problemi={len(issues)}",
                             full_json=args.json)
                if issues:
                    parser.exit(1, "\n".join(issues) + "\n")
            elif args.solo_lacune:
                regenerate(target, groups=discover(base) if semantic else None)
                progress.finish(details=f"lacune aggiornate | output={target}")
                print_result(dict(output=str(target)), f"Lacune aggiornate | {target}", full_json=args.json)
            else:
                build(base, target, args.workers, semantic=semantic)
                progress.finish(details=f"consegna pubblicata | output={target}")
                print_result(dict(output=str(target), semantic=semantic), f"Consegna | {target}", full_json=args.json)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
