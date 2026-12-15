"""Rigenera soltanto gli indici SQLite derivati dell'Explorer."""
import argparse
from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_scope, add_json_option, run_lots
from core.explorer.index_recovery import rebuild_lot


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    add_json_option(parser)
    parser.add_argument('--force', action='store_true', help='Ricostruisci anche gli indici correnti')
    parser.add_argument('--verbose', '-v', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    return run_lots(args, lambda root: rebuild_lot(root, force=args.force),
                    description='Explorer | indici persistenti')


if __name__ == '__main__':
    raise SystemExit(main())
