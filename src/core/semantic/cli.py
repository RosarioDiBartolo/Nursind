"""Shared run/lot scope and concise output for the semantic CLI."""
import argparse
import json
import logging
from pathlib import Path

from core.drive.logging_utils import setup_logging
from core.errors import PipelineError
from core.integration.review import select_lots
from core.pipeline.progress import progress_operation

logger = logging.getLogger(__name__)


def add_json_option(parser):
    parser.add_argument('--json', action='store_true',
                        help='Stampa il risultato JSON completo su stdout')


def add_scope(parser, *, require_lot=False):
    parser.add_argument('--run', type=Path, required=True, help='Directory contenente i lotti')
    parser.add_argument('--lot', required=require_lot, help='Lotto relativo alla run')


def print_result(result, summary, *, full_json=False):
    """Use explicit, bounded summaries; never serialize a whole result by default."""
    print(json.dumps(result, ensure_ascii=True) if full_json else summary)


def lot_command(description, action, argv=None, *, configured=False, steps=None):
    parser = argparse.ArgumentParser(description=description)
    add_scope(parser)
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    if steps is not None:
        parser.add_argument('steps', nargs='*', help=', '.join(steps))
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    results, errors = {}, {}
    with progress_operation(f'{description} | {args.run} | {args.lot or "tutti"}') as progress:
        try:
            roots = select_lots(args.run, args.lot)
        except (ValueError, OSError) as exc:
            progress.finish(status='failed')
            parser.exit(1, f'{exc}\n')
        progress.phase('Lotti', total=len(roots))
        for lot, root in roots.items():
            progress.set_activity(lot)
            try:
                if configured:
                    from core.config import load_pipeline_config
                    config = load_pipeline_config(root.parent / 'pipeline.json')
                    if config.paths.pipeline_root != root:
                        raise ValueError('pipeline.base_output_dir deve puntare agli artifacts del lotto')
                    result = (action(config, args.steps, args.verbose) if steps is not None
                              else action(config, args.verbose))
                else:
                    result = action(root)
                results[lot] = result
                if isinstance(result, dict) and 'stage' in result:
                    path = root / result['stage'] / 'run_manifest.json'
                    logger.info('%s | %s | generazione=%s | manifest=%s',
                                lot, result['stage'], result['generation'], path)
            except (PipelineError, ValueError, KeyError, OSError, RuntimeError) as exc:
                errors[lot] = str(exc)
                logger.error('%s | %s', lot, exc)
            finally:
                progress.advance()
        progress.finish(status='failed' if errors and not results else 'partial' if errors else None,
                        details=f"completati={len(results)} | errori={len(errors)} | run={args.run}")
    summary = f"lotti={len(roots)} | completati={len(results)} | errori={len(errors)} | run={args.run}"
    if len(results) == 1 and isinstance(next(iter(results.values())), dict):
        lot, result = next(iter(results.items()))
        if 'stage' in result:
            summary += f" | generazione={result['generation']} | manifest={roots[lot] / result['stage'] / 'run_manifest.json'}"
    print_result(dict(lots=results, errors=errors), summary, full_json=args.json)
    return int(bool(errors))
