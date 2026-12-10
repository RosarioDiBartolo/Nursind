"""Scheduled checks of already submitted reviews."""
import logging
import time

from core.integration.automation.browser import DownloadFailed, ServicePaused


logger = logging.getLogger(__name__)


async def watch_batch(queue, backend, page, row, *, interval, max_wait, download_enabled, downloads=None, retry_started=None):
    key = row["batch_id"]
    logger.info("Review watcher | %s | controllo conversazione", row["name"])
    try:
        result = await backend.check(page, row, download_enabled=download_enabled, downloads=downloads)
    except ServicePaused:
        queue.mark(key, "RUNNING", next_check=time.time() + interval, error="download_retry" if retry_started is not None else "service_paused")
        raise
    except Exception as exc:
        # Do not repeat an ambiguous browser download or resend the batch.
        logger.warning("Review watcher | %s | verifica non riuscita: %s",
                       row["name"], type(exc).__name__)
        error = ("download:" + type(exc.__cause__).__name__
                 if isinstance(exc, DownloadFailed) else f"check:{type(exc).__name__}")
        queue.mark(key, "UNCERTAIN", error=error)
        return "UNCERTAIN"
    if result == "COLLECTED":
        queue.mark(key, "COLLECTED")
    elif result == "READY":
        queue.mark(key, "READY")
    elif time.time() - (retry_started if retry_started is not None
                        else row["submitted_at"] or time.time()) >= max_wait:
        logger.warning("Review watcher | %s | timeout revisione", row["name"])
        queue.mark(key, "UNCERTAIN", error="download:review_timeout" if retry_started is not None else "review_timeout")
        return "UNCERTAIN"
    else:
        queue.mark(key, "RUNNING", next_check=time.time() + interval,
                   error="download_retry" if retry_started is not None else None)
    logger.info("Review watcher | %s | stato=%s", row["name"], result)
    return result
