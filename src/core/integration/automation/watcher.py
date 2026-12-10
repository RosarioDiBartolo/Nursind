"""Scheduled checks of already submitted reviews."""
import time

from core.integration.automation.browser import ServicePaused


async def watch_batch(queue, backend, page, row, *, interval, max_wait, download_enabled):
    key = row["batch_id"]
    try:
        result = await backend.check(page, row, download_enabled=download_enabled)
    except ServicePaused:
        queue.mark(key, "RUNNING", next_check=time.time() + interval, error="service_paused")
        raise
    except Exception as exc:
        # Do not repeat an ambiguous browser download or resend the batch.
        queue.mark(key, "UNCERTAIN", error=f"check:{type(exc).__name__}")
        return "UNCERTAIN"
    if result == "COLLECTED":
        queue.mark(key, "COLLECTED")
    elif result == "READY":
        queue.mark(key, "READY")
    elif time.time() - (row["submitted_at"] or time.time()) >= max_wait:
        queue.mark(key, "UNCERTAIN", error="review_timeout")
        return "UNCERTAIN"
    else:
        queue.mark(key, "RUNNING", next_check=time.time() + interval)
    return result
