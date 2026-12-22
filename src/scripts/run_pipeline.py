"""Run canonical semantic stages for one or more declared lots."""
import argparse
from dataclasses import replace
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.errors import PipelineError
from core.semantic.cli import add_cleanup_option, add_lot_option, add_json_option, run_lots
from core.semantic.pipeline import STEPS, run, select_steps
from core.pipeline.checkpoint_modes import ExecutionMode

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, required=True, help='Blocco con manifest e config')
    add_lot_option(parser)
    parser.add_argument('steps', nargs='*', help='Step espliciti, prima delle opzioni')
    parser.add_argument('--steps', dest='steps_csv', help='Step separati da virgola')
    parser.add_argument('--from', dest='start', help='Primo step incluso')
    parser.add_argument('--through', dest='end', help='Ultimo step incluso (collect_pdfs per fermarsi prima di Extract e OCR)')
    parser.add_argument('--skip', action='append', default=[])
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--resume', dest='mode', action='store_const', const=ExecutionMode.RESUME,
                       help='Riprende i checkpoint; verifica le fasi V2 non migrate')
    modes.add_argument('--verify', dest='mode', action='store_const', const=ExecutionMode.VERIFY,
                       help='Verifica anche i risultati completati')
    modes.add_argument('--refresh', dest='mode', action='store_const', const=ExecutionMode.REFRESH,
                       help='Aggiorna le sorgenti; non forza la ricostruzione OCR compatibile')
    parser.add_argument('--verify-retirement', action='store_true', help='Verifica integrità e individua artefatti V1 da archiviare; sola lettura')
    parser.add_argument('--dry-run', action='store_true', help='Mostra piano senza scrivere artefatti')
    parser.add_argument('--offline', action='store_true',
                        help='Solo extract_documents, usa esclusivamente i PDF verificati da Collect')
    parser.add_argument('--ocr-recovery', action='store_true',
                        help='Dopo Extract genera proposte OCR mirate (shadow, non modifica gli output)')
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
        if args.cleanup_generations and (args.dry_run or args.verify_retirement):
            raise ValueError('--cleanup-generations richiede una esecuzione V2 reale con --run')
        if args.verify_retirement:
            if selected or args.start or args.end or args.skip or args.mode or args.only_incomplete_pages or args.dry_run or args.offline or args.ocr_recovery:
                raise ValueError('--verify-retirement richiede --run senza selezione di step')
            from core.semantic.retirement import check_retirement
            return run_lots(args, check_retirement, description='Verifica dismissione V1')
        steps = select_steps(steps=selected, start=args.start, end=args.end, skip=args.skip)
        if args.ocr_recovery and 'extract_documents' not in steps:
            raise ValueError('--ocr-recovery richiede extract_documents')
        if args.offline and steps != ['extract_documents']:
            raise ValueError('--offline richiede --steps extract_documents')
        args.collect_pdfs = 'collect_pdfs' in steps and not args.dry_run
        expected = ['parse_documents']
        if args.only_incomplete_pages and steps != expected:
            raise ValueError('--only-incomplete-pages richiede solo lo step di parsing')

        def prepare(config):
            if not args.only_incomplete_pages:
                return config
            return replace(config, steps={**config.steps, 'extract_events': {
                **config.step('extract_events'), 'only_incomplete_pages': True}})

        def execute(config, verbose):
            config = prepare(config)
            if args.dry_run:
                result = dict(steps=steps, planned=True, output=str(config.paths.pipeline_root))
                if args.ocr_recovery:
                    result['ocr_recovery'] = 'shadow'
                if args.mode:
                    from core.semantic.resume import plan
                    result['plan'] = plan(config, steps, mode=args.mode)
                return result
            return run(config, steps, verbose, mode=args.mode, offline=args.offline, ocr_recovery=args.ocr_recovery)

        return run_lots(args, execute, configured=True, description='Pipeline V2')
    except (PipelineError, ValueError, OSError, RuntimeError) as exc:
        logger.error('%s', exc)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
