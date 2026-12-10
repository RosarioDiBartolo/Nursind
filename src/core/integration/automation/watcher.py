"""Scheduled checks of already submitted reviews."""
import logging
import time

from core.integration.automation.browser import ServicePaused


logger = logging.getLogger(__name__)


async def watch_batch(queue, backend, page, row, *, interval, max_wait, manager=None):
    key = row["batch_id"]
    logger.info("Review watcher | %s | controllo conversazione", row["name"])
    try:
        result = await backend.check(page, row)
    except ServicePaused:
        queue.mark(key, "RUNNING", next_check=time.time() + interval, error="service_paused")
        raise
    except Exception as exc:
        # Retry the registered conversation, never the original submission.
        delay = queue.schedule_retry(key, error=f"check:{type(exc).__name__}",
                                     interval=interval)
        logger.warning("Review watcher | %s | verifica non riuscita: %s | retry=%.1fs",
                       row["name"], type(exc).__name__, delay)
        return "UNCERTAIN"
    if result == "READY" and manager is not None:
        manager.enqueue(row)
        return "DOWNLOAD_QUEUED"
    if result == "COLLECTED":
        queue.mark(key, "COLLECTED")
    elif result == "READY":
        queue.mark(key, "READY")
    elif row["submitted_at"] is None or time.time() - row["submitted_at"] >= max_wait:
        reason = "unconfirmed_send" if row["submitted_at"] is None else "review_timeout"
        delay = queue.schedule_retry(key, error=reason, interval=interval)
        logger.warning("Review watcher | %s | revisione oltre soglia | retry=%.1fs",
                       row["name"], delay)
        return "UNCERTAIN"
    else:
        queue.mark(key, "RUNNING", next_check=time.time() + interval)
    logger.info("Review watcher | %s | stato=%s", row["name"], result)
    return result
