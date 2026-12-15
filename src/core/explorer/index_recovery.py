"""One-time backfill or repair of derived Explorer indexes, without republishing."""
from core.explorer.index_store import ensure_index
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.publication import manifest
from core.semantic.source import parser_lock, current_parsed


def rebuild_lot(root, *, force=False):
    results = {}
    with progress_operation(f'Explorer | recupero indici {root}', total=2) as progress:
        progress.phase('Attesa lock artefatti')
        with run_lease(parser_lock(root)):
            parsed = current_parsed(root)
            results['parsed'] = ensure_index(root,parsed,force=force)
            progress.advance()
            if (root/'effective/run_manifest.json').is_file():
                effective = manifest(root,'effective')
                if effective['parsed_generation'] != parsed['generation']:
                    raise ValueError('Effective e Parsed disallineati: eseguire merge')
                # Index the published generation even with pending manual periods.
                results['effective'] = ensure_index(root,effective,force=force)
            progress.advance()
        progress.finish(details=f'indici={len(results)} | output={root / "explorer"}')
    return results
