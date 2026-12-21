"""Shared run/lot scope and concise output for the semantic CLI."""
import argparse
import json
import logging
from time import monotonic
from pathlib import Path

from core.drive.logging_utils import setup_logging
from core.errors import PipelineError
from core.integration.review import select_lots
from core.pipeline.progress import progress_operation

logger = logging.getLogger(__name__)


def add_json_option(parser):
    parser.add_argument('--json', action='store_true',
                        help='Stampa il risultato JSON completo su stdout')


def add_lot_option(parser, *, single=False):
    options = {} if single else dict(nargs='+', action='extend')
    parser.add_argument('--lot', required=single, **options,
                        help='Lotto relativo alla run' if single else 'Uno o più lotti relativi alla run')


def add_scope(parser, *, require_lot=False):
    parser.add_argument('--run', type=Path, required=True, help='Directory contenente i lotti')
    add_lot_option(parser, single=require_lot)


def print_result(result, summary, *, full_json=False):
    """Use explicit, bounded summaries; never serialize a whole result by default."""
    print(json.dumps(result, ensure_ascii=True) if full_json else summary)


def add_cleanup_option(parser):
    parser.add_argument('--cleanup-generations', action='store_true',
                        help='Pulisce le generazioni obsolete a fine lotto; tutti gli altri lettori devono essere fermi')


def lot_command(description, action, argv=None, *, configured=False, allow_cleanup=False):
    parser = argparse.ArgumentParser(description=description)
    add_scope(parser)
    if allow_cleanup:
        add_cleanup_option(parser)
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    return run_lots(args, action, configured=configured, description=description)


def stage_command(description, stage, argv=None):
    from core.semantic.pipeline import run
    return lot_command(description, lambda config, verbose: run(config, [stage], verbose),
                       argv, configured=True)


def run_lots(args, action, *, configured=False, description='Pipeline'):
    started = monotonic()
    collection = None
    results, errors, cleanup_errors = {}, {}, {}
    extraction_outcomes = []
    partial_lots = []
    cleanup_requested = getattr(args, 'cleanup_generations', False)
    if cleanup_requested:
        logger.warning('Cleanup a fine lotto: tutti gli altri lettori devono essere fermi')
    with progress_operation(f'{description} | {args.run} | {args.lot or "tutti"}') as progress:
        try:
            roots = select_lots(args.run, args.lot)
        except (ValueError, OSError) as exc:
            progress.finish(status='failed')
            logger.error('%s', exc)
            print_result(dict(lots={}, errors={'scope': str(exc)}), str(exc), full_json=args.json)
            return 1
        progress.phase('Lotti', total=len(roots))
        for lot, root in roots.items():
            progress.set_activity(lot)
            try:
                if configured:
                    from core.config import load_lot_config
                    config = load_lot_config(root.parent)
                    if config.paths.pipeline_root != root:
                        raise ValueError('Percorso artifacts non canonico')
                    result = action(config, args.verbose)
                else:
                    result = action(root)
                results[lot] = result
                if isinstance(result, dict):
                    extracted = [outcome for outcome in result.get("outcomes", [])
                                 if outcome.get("step") == "extract_documents" and "stats" in outcome]
                    extraction_outcomes.extend(extracted)
                    if any(outcome.get("status") in {"warning", "interrupted"}
                           for outcome in result.get("outcomes", [])):
                        partial_lots.append(lot)
                    if any(outcome.get("status") == "interrupted" for outcome in result.get("outcomes", [])):
                        break
                if isinstance(result, dict) and 'stage' in result:
                    path = root / result['stage'] / 'run_manifest.json'
                    logger.info('%s | %s | generazione=%s | manifest=%s',
                                lot, result['stage'], result['generation'], path)
                if cleanup_requested:
                    from core.semantic.generation_cleanup import cleanup_lot
                    try:
                        cleanup = cleanup_lot(root)
                        results[lot] = dict(result, cleanup=cleanup)
                        logger.info('%s | cleanup | eliminati=%d | rinviati=%d | byte=%d',
                                    lot, len(cleanup['removed']), len(cleanup['deferred']),
                                    cleanup['removed_bytes'])
                        if cleanup['deferred']:
                            cleanup_errors[lot] = 'Rimozioni rinviate; ripetere cleanup a lettori fermi'
                    except (PipelineError, ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
                        cleanup_errors[lot] = str(exc)
                        logger.warning('%s | elaborazione completata, cleanup non eseguito: %s', lot, exc)
            except (PipelineError, ValueError, KeyError, OSError, RuntimeError) as exc:
                errors[lot] = str(exc)
                logger.error('%s | %s', lot, exc)
            finally:
                progress.advance()
        if getattr(args, 'collect_pdfs', False):
            from core.documents.collection.reports import block_report
            progress.set_activity('Pubblicazione report Collect PDF')
            collection = block_report(args.run, roots, results, started)
        progress.finish(status='failed' if errors and not results else 'partial' if errors or cleanup_errors or partial_lots else None,
                        details=f"completati={len(results)} | errori={len(errors)} | run={args.run}")
    summary = f"lotti={len(roots)} | completati={len(results)} | errori={len(errors)} | run={args.run}"
    if len(results) == 1 and isinstance(next(iter(results.values())), dict):
        lot, result = next(iter(results.items()))
        for outcome in result.get("outcomes", []):
            if "progress" in outcome:
                summary += f" | stato={outcome['progress']}"
        if 'stage' in result:
            summary += f" | generazione={result['generation']} | manifest={roots[lot] / result['stage'] / 'run_manifest.json'}"
    if getattr(args, 'dry_run', False) and results:
        summary += " | piano: " + (", ".join(next(iter(results.values()))['steps']) or "nessuno step")
    output = dict(lots=results, errors=errors)
    if collection:
        output['collect_pdfs'] = collection
        stats = collection['stats']
        coverage = 'non verificata' if stats['included'] is None else (
            'vuoto' if collection['empty'] else f"{stats['available']}/{stats['included']}")
        summary += (f" | PDF {collection['status']} {coverage} | nuovi={stats['new']} "
                    f"riusi={stats['reused']} unici={stats['unique_pdfs']} | report={collection['report']}")
    if extraction_outcomes:
        keys = ("succeeded", "failed", "skipped_included", "documents_reused", "pages_executed", "pages_reused", "reused")
        if getattr(args, 'offline', False):
            keys = ("available", "documents_reused", "blocked", "pending", "succeeded", "failed", "ocr_pages_executed")
        totals = {key: sum(item["stats"].get(key, 0) for item in extraction_outcomes)
                  for key in keys if getattr(args, "offline", False) or any(key in item["stats"] for item in extraction_outcomes)}
        summary += " | estrazione: " + ", ".join(f"{key}={value}" for key, value in totals.items())
        if len(extraction_outcomes) == 1 and 'report' in extraction_outcomes[0]:
            summary += f" | report={extraction_outcomes[0]['report']}"
        elif getattr(args, 'offline', False):
            summary += " | report=<lot>/artifacts/documents/offline.report.json"
    if partial_lots:
        summary += f" | lotti parziali={len(partial_lots)}"
        output["partial_lots"] = partial_lots
    if cleanup_requested:
        output['cleanup_errors'] = cleanup_errors
        summary += f" | errori cleanup={len(cleanup_errors)}"
    print_result(output, summary, full_json=args.json)
    return 1 if errors or cleanup_errors else 2 if partial_lots else 0
