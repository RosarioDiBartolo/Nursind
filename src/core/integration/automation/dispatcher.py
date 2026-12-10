"""Dispatch a claimed batch and persist the accepted conversation."""
from core.integration.automation.browser import ServicePaused


async def dispatch_batch(queue, backend, page, project, row, delay):
    key = row["batch_id"]
    try:
        url = await backend.dispatch(
            page, project, row, on_url=lambda url: queue.record_url(key, url))
        queue.submitted(key, url, delay)
    except ServicePaused:
        queue.mark(key, "UNCERTAIN", error="service_paused_during_dispatch")
        raise
    except Exception as exc:
        # An exception after Send may still correspond to an accepted turn.
        queue.mark(key, "UNCERTAIN", error=f"dispatch:{type(exc).__name__}")
        return False
    return True
