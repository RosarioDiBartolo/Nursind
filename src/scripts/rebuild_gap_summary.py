"""Rigenera soltanto i riepiloghi delle lacune da Parsed ed Effective pubblicati."""
import argparse
import logging
from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_json_option, add_scope, print_result
from core.semantic.summary_recovery import recover

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    add_json_option(parser)
    parser.add_argument('--verbose', '-v', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        result, message = recover(args.run, args.lot)
    except (ValueError, KeyError, OSError, RuntimeError) as exc:
        logger.error('Riepiloghi | %s', exc)
        result, message = dict(errors={'run':str(exc)}), 'Errore nella generazione dei riepiloghi'
    print_result(result, message, full_json=args.json)
    return int(bool(result['errors']))


if __name__ == '__main__':
    raise SystemExit(main())
