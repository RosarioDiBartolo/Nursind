"""Unisce i lotti di origine e ricrea una cartella di consegna per gruppo."""

import argparse
from pathlib import Path
from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.consegna.plan import discover, prerequisites
from core.tools.consegna.service import build
from core.tools.consegna.lacune import regenerate

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--blocco", type=Path, default=Path(__file__).resolve().parents[2] / "runs/Blocco 1"
    )
    parser.add_argument(
        "--destinazione", default="Consegna", help="Nome della nuova cartella nel blocco"
    )
    parser.add_argument("--workers", type=int, default=3)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--verifica', action='store_true', help='Mostra gruppi, criteri e artefatti mancanti senza scrivere file')
    modes.add_argument("--solo-lacune", action="store_true",
                        help="Aggiorna solo lacune CSV/PDF dalla copertura esistente")
    parser.add_argument("--semantic-v2", action="store_true", help="Usa esclusivamente gli eventi effettivi filtrati v2")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    if args.workers < 1:
        parser.error("--workers deve essere positivo")
    base = args.blocco.resolve()
    target = (base / args.destinazione).resolve()
    if target.parent != base:
        parser.error("La destinazione deve essere una cartella direttamente sotto il blocco.")
    try:
        if args.verifica:
            groups = discover(base)
            for group in groups:
                print(f"{group.name}: {len(group.roots)} lotti, criterio {group.rule}")
            issues = prerequisites(groups, semantic=args.semantic_v2)
            if issues:
                parser.exit(1, "\n".join(issues) + "\n")
        elif args.solo_lacune:
            regenerate(target)
        else:
            build(base, target, args.workers, semantic=args.semantic_v2)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
