"""Rebuild derivative reports only. Published generations remain immutable."""
import logging

from core.drive.io_json import write_json
from core.semantic.generation_storage import retire_external_summary
from core.integration.review import select_lots
from core.pipeline.completion import track_progress
from core.pipeline.task_store import run_lease
from core.pipeline.progress import progress_operation
from core.semantic.diagnostics import POLICY
from core.semantic.gap_summary import FIELDS, VERSION, comparison, totals
from core.semantic.source import parser_lock
from core.semantic.summary_migration import migrate_active
from core.semantic.publication import generation, manifest

logger = logging.getLogger(__name__)
STAGES = ('parsed', 'effective')


def _check(root, ids):
    if any(manifest(root, stage)['generation'] != ident for stage, ident in ids.items()):
        raise ValueError('Generazione cambiata durante la lettura, ripetere a pipeline conclusa')


def _lot(root, lot):
    with progress_operation(f'Riepiloghi | {lot}') as progress:
        progress.phase(f'{lot} | attesa lock pubblicazione')
        with run_lease(parser_lock(root)):
            reports, changed = migrate_active(root)
            data = reports['effective']
            for stage in STAGES:
                path = generation(root, stage) / 'gap_summary.json'
                retire_external_summary(root, manifest(root, stage))
                from core.explorer.index_store import publish_index
                publish_index(root, manifest(root, stage))
                logger.info('%s | %s | pagine critiche=%d | output=%s',
                            lot, stage, reports[stage]['delivery']['pages'], path)
        progress.finish(details=f'manifest aggiornati={len(changed)} | riepiloghi=2 | output={root}')
    return dict(schema_version=VERSION, lot=lot, generations=data['generations'], diagnostic_policy=POLICY,
                policy=data['policy'], merge_algorithm=data['merge_algorithm'], comparison=data['comparison'],
                **{stage:{k:reports[stage][k] for k in FIELDS} for stage in STAGES})


def recover(run, lots=None):
    results, errors = {}, {}
    output = None
    with progress_operation(f'Rigenerazione riepiloghi | {run}') as progress:
        roots = select_lots(run, lots)
        for lot, root in track_progress(roots.items(), total=len(roots), stage='Riepiloghi per lotto'):
            try:
                results[lot] = _lot(root, lot)
            except (OSError, ValueError, KeyError, RuntimeError) as exc:
                # Document validation errors may contain source paths or employee data.
                reason = str(exc) if str(exc).startswith(('Effective e Parsed', 'Generazione cambiata')) else (
                    f'{type(exc).__name__} nella verifica o pubblicazione dei riepiloghi')
                errors[lot] = reason
                logger.error('%s | riepiloghi non aggiornati | %s', lot, reason)
        block = None
        if not lots and not errors:
            progress.phase('Verifica generazioni e pubblicazione riepilogo blocco')
            for lot, item in results.items():
                _check(roots[lot], item['generations'])
            stages = {s:totals(item[s] for item in results.values()) for s in STAGES}
            block = dict(schema_version=VERSION, stage='block', diagnostic_policy=POLICY,
                         **stages, comparison=comparison(**stages), lots=results)
            output = run / 'gap_summary.json'
            write_json(str(output), block)
        message = (f'lotti={len(roots)} | completati={len(results)} | errori={len(errors)} | '
                   f'pagine critiche Effective={sum(v["effective"]["delivery"]["pages"] for v in results.values())} | '
                   f'output={output or run}')
        if output is None:
            message += ' | riepilogo blocco invariato'
        progress.finish(status='failed' if not results else 'partial' if errors else 'success', details=message)
    return dict(output=str(output) if output else None, errors=errors,
                **(block or dict(lots=results))), message
