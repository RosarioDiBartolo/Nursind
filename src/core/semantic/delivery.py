"""Pin immutable semantic inputs for delivery; never merge at delivery time."""
from core.pipeline.task_store import run_lease
from core.semantic.downstream import current_effective,current_filtered
from core.semantic.publication import generation,manifest


def delivery_sources(root):
    with run_lease(root/'events/.event-writer.lock'):
        effective = current_effective(root)
        filtered = current_filtered(root)
        parsed = manifest(root,'parsed')
        return {'parsed':generation(root,'parsed',parsed),
                'effective':generation(root,'effective',effective), 'filtered':filtered}
