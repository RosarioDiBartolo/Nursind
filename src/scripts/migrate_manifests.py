"""Migrate one operational block from per-lot configs to manifests (offline)."""
import argparse
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.manifest_migration import migrate
from core.semantic.cli import add_json_option, print_result

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, required=True)
    parser.add_argument('--apply', action='store_true', help='Scrive e verifica prima di rimuovere i file precedenti')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        result = migrate(args.run, apply=args.apply)
    except Exception as exc:
        logger.error('Migrazione fallita: %s', exc)
        print_result({'status': 'failed', 'error': str(exc)}, 'Migrazione fallita', full_json=args.json)
        return 1
    print_result(result, f"{result['status']} | lotti={result['lots']} | override={result['overrides']} | config={result['config']}", full_json=args.json)
    return 2 if result['status'] == 'partial' else 0


if __name__ == '__main__':
    raise SystemExit(main())
