"""Remove obsolete semantic generations. Stop all pipeline/Explorer/delivery readers first."""
import argparse
import logging

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.integration.review import select_lots
from core.semantic.cli import add_scope, add_json_option, print_result
from core.semantic.generation_cleanup import cleanup_lot

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    parser.add_argument('--dry-run', action='store_true', help='Verifica e mostra il piano senza rimuovere file')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    results, errors = {}, {}
    logger.warning('Cleanup offline: fermare pipeline, Explorer, consegne e altri lettori prima di procedere')
    try:
        roots = select_lots(args.run, args.lot)
    except (ValueError, OSError) as exc:
        print_result(dict(lots={}, errors={'scope': str(exc)}), str(exc), full_json=args.json)
        return 1
    for lot, root in roots.items():
        try:
            result = cleanup_lot(root, dry_run=args.dry_run)
            results[lot] = result
            logger.info('%s | attive=%d | candidate=%d | eliminate=%d | rinviate=%d | byte=%d',
                        lot, len(result['active']), len(result['candidates']),
                        len(result['removed']), len(result['deferred']),
                        result['planned_bytes'] if args.dry_run else result['removed_bytes'])
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            errors[lot] = str(exc)
            logger.error('%s | cleanup non eseguito: %s', lot, exc)
    count = sum(len(r['candidates' if args.dry_run else 'removed']) for r in results.values())
    size = sum(r['planned_bytes' if args.dry_run else 'removed_bytes'] for r in results.values())
    deferred = sum(len(r['deferred']) for r in results.values())
    print_result(dict(lots=results, errors=errors, dry_run=args.dry_run),
                 f'lotti={len(roots)} | {"candidati" if args.dry_run else "eliminati"}={count} | '
                 f'byte={size} | GiB={size / 1024**3:.3f} | rinviati={deferred} | errori={len(errors)}',
                 full_json=args.json)
    return int(bool(errors or deferred))


if __name__ == '__main__':
    raise SystemExit(main())
