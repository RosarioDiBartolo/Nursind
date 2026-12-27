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
    parser.add_argument('--through', dest='end', help='Ultimo step incluso (collect_pdfs prima di OCR; analyze_documents per sequenza Scan/Collect/Analyze)')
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
    parser.add_argument('--analysis-census', type=Path, help='Census congelato opzionale per Analyze Documents')
    parser.add_argument('--analysis-census-sha', help='SHA-256 del census completo')
    parser.add_argument('--analysis-new-job', action='store_true', help='Nuova analisi; conserva i job precedenti')
    parser.add_argument('--analysis-max-pages', type=int, help='Budget pagine per questo passaggio Analyze')
    parser.add_argument('--analysis-max-seconds', type=float, help='Budget secondi per la diagnosi Analyze')
    parser.add_argument('--analysis-max-iterations', type=int, help='Numero massimo di iterazioni per pagina (default 3)')
    parser.add_argument('--analysis-max-regions', type=int, help='Budget ROI OCR locali per recupero (default 100, 0 disabilita)')
    parser.add_argument('--analysis-recovery-seconds', type=float, help='Budget secondi del recupero locale')
    parser.add_argument('--analysis-recovery-pages', type=int, help='Budget pagine candidate per recupero locale')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    add_cleanup_option(parser)
    parser.epilog = 'Ordine canonico legacy: ' + ', '.join(STEPS) + '; Analyze: --steps analyze_documents su checkpoint esistenti, oppure --through analyze_documents per Scan/Collect/Analyze (Extract+Parse interni).'
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    selected = list(args.steps)
    if args.steps_csv:
        selected.append(args.steps_csv)

    try:
        analysis_options = any(getattr(args,name) is not None for name in (
            'analysis_census','analysis_census_sha','analysis_max_pages','analysis_max_seconds',
            'analysis_max_iterations','analysis_max_regions','analysis_recovery_seconds','analysis_recovery_pages')) or args.analysis_new_job
        explicit=[part.strip() for value in selected for part in value.split(',') if part.strip()]
        if args.end=='analyze_documents' or 'analyze_documents' in explicit:
            from core.semantic.analysis_sequence import want_sequence
            if want_sequence(explicit,args.start,args.end):
                if args.skip or args.lot or args.verify_retirement or args.cleanup_generations or args.offline or args.ocr_recovery or args.only_incomplete_pages or args.mode==ExecutionMode.REFRESH:
                    raise ValueError('Sequenza Analyze richiede il blocco intero, solo Resume e nessuna opzione di retry/cleanup')
                from core.semantic.analysis_sequence import sequence
                from core.semantic.cli import print_result
                options={name:getattr(args,'analysis_'+name) for name in ('census','census_sha','max_pages','max_seconds','max_iterations','max_regions','recovery_seconds','recovery_pages') if getattr(args,'analysis_'+name) is not None}
                report=sequence(args.run,dry_run=args.dry_run or args.mode==ExecutionMode.VERIFY,resume=args.mode==ExecutionMode.RESUME,new_job=args.analysis_new_job,verbose=args.verbose,progress_fn=lambda x:logger.info('Analyze | %s | %s/%s | %s pag/s | ETA %s s',x['block'],x['done'],x['total'],x['pages_per_second'],x['eta_seconds']),**options)
                status=report['status'];lots=report.get('lots',[]);ready=sum(x['status']=='OK' for x in lots);analysis=report.get('analysis')
                analyzed=analysis.get('analysis',{}) if isinstance(analysis,dict) else {}
                print_result(report,f"Scan/Collect/Analyze | {report['block']} | {status} | lotti verificati {ready}/{len(lots)} | pagine analizzate {analyzed.get('done',0)}/{report['pages']} | nessuna Composition",full_json=args.json)
                return 1 if status in ('ERROR','HOLD_UPSTREAM','HOLD_NEW_ANALYSIS_JOB_REQUIRED','PAUSED_UPSTREAM') else 0
        if 'analyze_documents' in explicit:
            if explicit!=['analyze_documents'] or args.start or args.end or args.skip or args.lot:
                raise ValueError('analyze_documents richiede il blocco intero e --steps analyze_documents da solo')
            if args.verify_retirement or args.cleanup_generations or args.offline or args.ocr_recovery or args.only_incomplete_pages or args.mode==ExecutionMode.REFRESH:
                raise ValueError('Analyze non esegue Refresh/Extract/Parse/cleanup; usa solo i checkpoint esistenti')
            from core.semantic.analysis_pipeline import execute_block
            from core.semantic.cli import print_result
            options={name:getattr(args,'analysis_'+name) for name in ('census','census_sha','max_pages','max_seconds','max_iterations','max_regions','recovery_seconds','recovery_pages') if getattr(args,'analysis_'+name) is not None}
            report=execute_block(args.run,dry_run=args.dry_run or args.mode==ExecutionMode.VERIFY,resume=args.mode==ExecutionMode.RESUME,new_job=args.analysis_new_job,progress_fn=lambda x:logger.info('Analyze | %s | %s/%s | %s pag/s | ETA %s s',x['block'],x['done'],x['total'],x['pages_per_second'],x['eta_seconds']),**options)
            status=report['status'];analysis=report.get('analysis') or {}
            print_result(report,f"Analyze Documents | {report['block']} | {status} | {analysis.get('done',0)}/{report['pages']} | solo evidenze, nessuna pubblicazione",full_json=args.json)
            return 1 if status=='ERROR' else 0
        if analysis_options:
            raise ValueError('Le opzioni --analysis-* richiedono --steps analyze_documents')
        if 'analyze_documents' in (args.start,args.end):
            raise ValueError('Analyze è ancora un passo esplicito: usa --steps analyze_documents')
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
