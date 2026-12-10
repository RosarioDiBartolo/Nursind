"""Publish canonical parsed documents; recover an interrupted semantic publication."""
import argparse
from dataclasses import replace

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_scope, add_json_option, run_lots
from core.semantic.parse_runtime import recover_publication
from core.semantic.source import adopt_existing
from core.semantic.pipeline import run_parse


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--adopt-existing', action='store_true',
                       help='Verifica e rende autonoma una generazione già migrata, senza cambiarla')
    modes.add_argument('--recover-publication', action='store_true',
                       help='Ricostruisce parsed da eventi già pubblicati, senza OCR o parsing')
    modes.add_argument('--only-incomplete-pages', action='store_true',
                       help='Rielabora solo le pagine non complete')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    if args.adopt_existing:
        return run_lots(args, adopt_existing, description='Adopt Parsed Documents')
    if args.recover_publication:
        return run_lots(args, recover_publication, description='Recupero pubblicazione Parsed Documents')

    def action(config, verbose):
        if args.only_incomplete_pages:
            config = replace(config, steps={**config.steps, 'extract_events': {
                **config.step('extract_events'), 'only_incomplete_pages': True}})
        return run_parse(config, verbose)

    return run_lots(args, action, configured=True, description='Parse Documents')


if __name__ == '__main__':
    raise SystemExit(main())
