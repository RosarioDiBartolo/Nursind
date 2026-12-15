"""Run canonical semantic stages for one or more lots.

Explicit --config is retained for existing V1 coordinators.
"""
import argparse
from dataclasses import replace
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.config import load_pipeline_config
from core.drive.logging_utils import setup_logging
from core.errors import PipelineError
from core.pipeline.runner import run_pipeline_steps, select_pipeline_steps
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_cleanup_option, add_lot_option, add_json_option, print_result, run_lots
from core.semantic.pipeline import STEPS, run, select_steps

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--run', type=Path, help='Directory contenente i lotti')
    scope.add_argument('--config', type=Path, help='Solo coordinatori legacy V1')
    add_lot_option(parser)
    parser.add_argument('steps', nargs='*', help='Step espliciti, prima delle opzioni')
    parser.add_argument('--steps', dest='steps_csv', help='Step separati da virgola')
    parser.add_argument('--from', dest='start', help='Primo step incluso')
    parser.add_argument('--through', dest='end', help='Ultimo step incluso')
    parser.add_argument('--skip', action='append', default=[])
    parser.add_argument('--resume', action='store_true', help='Riusa le fasi V2 verificabili; ricalcola le altre')
    parser.add_argument('--verify-retirement', action='store_true', help='Verifica integrità e individua artefatti V1 da archiviare; sola lettura')
    parser.add_argument('--dry-run', action='store_true', help='Mostra piano senza scrivere artefatti')
    parser.add_argument('--only-incomplete-pages', action='store_true')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    add_cleanup_option(parser)
    parser.epilog = 'Ordine canonico: ' + ', '.join(STEPS)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    selected = list(args.steps)
    if args.steps_csv:
        selected.append(args.steps_csv)

    try:
        if args.cleanup_generations and (args.config or args.dry_run or args.verify_retirement):
            raise ValueError('--cleanup-generations richiede una esecuzione V2 reale con --run')
        if args.verify_retirement:
            if args.config or selected or args.start or args.end or args.skip or args.resume or args.only_incomplete_pages or args.dry_run:
                raise ValueError('--verify-retirement richiede --run senza selezione di step')
            from core.semantic.retirement import check_retirement
            return run_lots(args, check_retirement, description='Verifica dismissione V1')
        if args.config and args.resume:
            raise ValueError('--resume richiede --run (V2)')
        selector = select_pipeline_steps if args.config else select_steps
        steps = selector(steps=selected, start=args.start, end=args.end, skip=args.skip)
        expected = ['extract_events'] if args.config else ['parse_documents']
        if args.only_incomplete_pages and steps != expected:
            raise ValueError('--only-incomplete-pages richiede solo lo step di parsing')

        def prepare(config):
            if not args.only_incomplete_pages:
                return config
            return replace(config, steps={**config.steps, 'extract_events': {
                **config.step('extract_events'), 'only_incomplete_pages': True}})

        if args.config:
            if args.lot:
                raise ValueError('--lot richiede --run')
            logger.warning('Modalità V1 riservata ai coordinatori legacy; usare --run per V2')
            config = prepare(load_pipeline_config(args.config))
            if (config.paths.pipeline_root / 'parsed/run_manifest.json').exists():
                raise ValueError('Lotto V2: usare --run e --lot; la modalità V1 non può modificare artefatti migrati')
            with progress_operation('Pipeline V1 | ' + str(args.config)):
                if not args.dry_run and steps:
                    run_pipeline_steps(config, steps=steps, verbose=args.verbose)
            print_result(dict(steps=steps, planned=args.dry_run),
                         ('piano: ' if args.dry_run else 'step: ') + ', '.join(steps),
                         full_json=args.json)
            return 0

        def execute(config, verbose):
            config = prepare(config)
            if args.dry_run:
                result = dict(steps=steps, planned=True, output=str(config.paths.pipeline_root))
                if args.resume:
                    from core.semantic.resume import plan
                    result['plan'] = plan(config, steps)
                return result
            return run(config, steps, verbose, resume=args.resume)

        return run_lots(args, execute, configured=True, description='Pipeline V2')
    except (PipelineError, ValueError, OSError, RuntimeError) as exc:
        logger.error('%s', exc)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
