"""Use S2 receipts for SQLite Parse. Retain standalone and interrupted V1 recovery."""
import json
import logging

from core.drive.fs_utils import atomic_output
from core.drive.io_json import load_json, write_json
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.parsing import publish_from_directory
from core.semantic.input_coverage import verify_inputs
from core.semantic.publication import generation, read_documents, manifest
from core.semantic.source import (
    current_parsed, parser_lock, parser_manifest, parser_work, pending_path,
    seal_source, verify_parsed,
)

logger = logging.getLogger(__name__)
RAW_FILES = ('events.csv', 'pages.csv', 'page_evidence.jsonl', 'run_manifest.json',
             'review_queue.csv', 'unresolved_evidence.csv')


def _discard_projections(work):
    for name in RAW_FILES:
        try:
            (work / name).unlink(missing_ok=True)
        except OSError:
            logger.warning('Parser workspace | cleanup deferred: %s', name)


def _seed_selective(root, work):
    if not (root / 'parsed/run_manifest.json').is_file():
        return
    info = current_parsed(root)
    verify_parsed(root, info)
    prior = parser_manifest(root, info)
    if not prior:
        raise ValueError('Selective parsing requires original parser provenance; use full Parse Documents')
    source = generation(root, 'parsed', info)
    work.mkdir(parents=True, exist_ok=True)
    with (source / 'events.csv').open('rb') as src, atomic_output(work / 'events.csv', 'wb') as dst:
        from shutil import copyfileobj
        copyfileobj(src, dst)
    from core.events.extraction.writers import PAGE_COLUMNS, write_rows_csv
    documents = list(read_documents(root, 'parsed', info))
    rows = [dict(p['page_record'], quality_state=p['quality'].get('documentary_state', p['quality']['parser']),
                 review_required=p['quality'].get('functional_state') == 'REVIEW_REQUIRED') for d in documents for p in d['pages']]
    write_rows_csv(rows=rows, columns=PAGE_COLUMNS, out_csv=work/'pages.csv')
    with atomic_output(work / 'page_evidence.jsonl', encoding='utf-8') as stream:
        for doc in documents:
            for page in doc['pages']:
                stream.write(json.dumps({**page['diagnostics'], 'page_ref': page['page_ref']},
                                        ensure_ascii=False) + '\n')
    write_json(str(work / 'run_manifest.json'), prior)


def _finish(root, work, progress):
    progress.phase('Parse Documents | pubblicazione semantica')
    result = publish_from_directory(root, work)
    progress.phase('Parse Documents | registrazione sorgente canonica')
    verify_parsed(root, result)
    seal_source(root, result, work)
    pending_path(root).unlink()
    _discard_projections(work)
    return result


def parse_config(config, verbose, *, mode='resume'):
    root = config.paths.pipeline_root
    # Guard the common entry point even if the Extract inventory index is
    # temporarily absent. Never fall into legacy full parsing over mixed data.
    pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    if ((pointer.is_file() and load_json(str(pointer)).get('scoped_parser'))
            or (pending.is_file() and load_json(str(pending)).get('phase') in
                ('scoped','scoped_rollback','page_reprocess_apply','page_reprocess_rollback'))):
        raise ValueError('Scoped parser publication: use explicit protected scoped admission or recovery')
    if (root / 'documents/included_documents.index.json').exists():
        from core.semantic.parse_checkpoints import run_parse
        return run_parse(config, mode=mode)
    return _legacy_parse(config, verbose)


def _legacy_parse(config, verbose):
    from core.pipeline.steps import run_extract_events_step
    root = config.paths.pipeline_root
    work = parser_work(root)
    pending = pending_path(root)
    selective = bool(config.step('extract_events').get('only_incomplete_pages'))
    with progress_operation(f'Parse Documents | {root}') as progress:
        progress.phase('Parse Documents | acquisizione lock canonico')
        with run_lease(parser_lock(root)):
            progress.phase('Parse Documents | controllo inventario e CSV')
            verify_inputs(root)
            if pending.exists():
                phase = load_json(str(pending))['phase']
                if phase == 'ready':
                    raise ValueError('Parser output ready; run parse_documents.py --recover-publication')
                if selective:
                    raise ValueError('Interrupted parser attempt; retry full Parse Documents to recover safely')
            elif selective:
                progress.phase('Parse Documents | ricostruzione baseline selettiva')
                _seed_selective(root, work)
            write_json(str(pending), {'phase': 'running'})
            progress.phase('Parse Documents | motori strutturali')
            report = run_extract_events_step(config, verbose, output_dir=work)
            write_json(str(pending), {'phase': 'ready'})
            result = _finish(root, work, progress)
            stats = report.get('stats', {}) if isinstance(report, dict) else {}
            counts = {k: v for k, v in stats.items() if isinstance(v, int)}
            progress.finish(status='partial' if stats.get('files_error') or stats.get('pages_error') or stats.get('review_pages') else None,
                            details=f"documenti={len(result['document_hashes'])} | contatori parser={counts} | output={root / 'parsed/run_manifest.json'}")
        from core.workspace.store import sync_registered
        sync_registered(root)
        return result


def recover_publication(root):
    with progress_operation(f'Recover Parsed Documents | {root}') as progress:
        progress.phase('Recover Parsed Documents | acquisizione lock canonico')
        with run_lease(parser_lock(root)):
            pending = pending_path(root)
            if pending.is_file():
                if load_json(str(pending))['phase'] != 'ready':
                    raise ValueError('Parser output not finalized; retry full Parse Documents')
                result = _finish(root, parser_work(root), progress)
            else:
                # Explicit recovery for pre-adoption migrations only.
                info = manifest(root, 'parsed') if (root / 'parsed/run_manifest.json').is_file() else None
                if info and info.get('storage') == 'sqlite':
                    verify_parsed(root, info)
                    progress.finish(details=f"SQLite | documenti={len(info['document_hashes'])}")
                    return info
                if info and (root / 'parsed/sources' / (info['generation'] + '.json')).is_file():
                    # A corrupt sealed source must fail, never silently publish an old V1 generation.
                    result = current_parsed(root)
                    verify_parsed(root, result)
                else:
                    progress.phase('Recover Parsed Documents | pubblicazione precedente')
                    result = publish_from_directory(root, root / 'events')
                    verify_parsed(root, result)
                    seal_source(root, result, root / 'events')
            progress.finish(details=f"documenti={len(result['document_hashes'])} | output={root / 'parsed/run_manifest.json'}")
        from core.workspace.store import sync_registered
        sync_registered(root)
        return result
