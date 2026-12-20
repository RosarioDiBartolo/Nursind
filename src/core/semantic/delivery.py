"""Pin immutable semantic inputs for delivery; never merge at delivery time."""
from core.pipeline.task_store import run_lease
from core.pipeline.progress import progress_operation
from core.semantic.downstream import current_filtered
from core.semantic.publication import generation,manifest
from core.semantic.source import parser_lock


def delivery_sources(root):
    with progress_operation(f'Delivery integrity | {root}') as progress, run_lease(parser_lock(root)):
        progress.phase('Delivery integrity | verifica checksum parsed/effective/filtered')
        filtered = current_filtered(root)
        effective = manifest(root, 'effective')
        parsed = manifest(root,'parsed')
        progress.finish(details=f'generazioni verificate=3 | output={filtered}')
        return {'parsed':parsed if parsed.get('storage') == 'sqlite' else generation(root,'parsed',parsed),
                'effective':generation(root,'effective',effective), 'filtered':filtered}
