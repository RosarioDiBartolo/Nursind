"""Independent send, watch and download roles over one durable queue."""
import asyncio
import logging

from core.integration.automation import browser
from core.integration.automation.dispatcher import dispatch_batch
from core.integration.automation.download_manager import DownloadManager
from core.integration.automation.downloads import reconcile
from core.integration.automation.watcher import watch_batch
from core.integration.automation.pacing import cooldown, validate_delay
from core.integration.distributed import collect

logger = logging.getLogger(__name__)


async def operate(queue, pages, *, project, downloads, delay, interval, max_wait,
                  max_inflight, download_enabled, progress, backend=browser,
                  dispatch_limit=None, dispatch_workers=1, download_workers=2,
                  dispatch_delay=0, watch_delay=0, download_delay=0):
    """Reuse dedicated sender tabs after confirmed sends; watch all known chats."""
    if dispatch_limit is not None and dispatch_limit < 0:
        raise ValueError("dispatch_limit must be non-negative")
    if max_inflight < 0 or dispatch_workers < 1 or download_workers < 1:
        raise ValueError("Invalid worker count or in-flight limit")
    for seconds in (dispatch_delay, watch_delay, download_delay):
        validate_delay(seconds)
    dedicated = 0 if dispatch_limit == 0 else dispatch_workers
    if len(pages) <= dedicated:
        raise ValueError("At least one independent watcher tab is required")
    paused = asyncio.Event()
    wake = asyncio.Event()
    dispatched = confirmed = 0
    sending = dedicated
    remaining = len(pages)
    manager = (DownloadManager(queue, backend, pages[dedicated], downloads, wake,
                               workers=download_workers, interval=interval,
                               download_delay=download_delay)
               if download_enabled else None)
    logger.info("Review automation | dispatcher=%d | watcher=%d | download=%d | "
                "max_inflight=%s | limite=%s", dedicated, len(pages) - dedicated,
                download_workers if manager else 0, max_inflight or "illimitato locale",
                dispatch_limit if dispatch_limit is not None else "intero lotto")

    logger.info("Review automation | pause per worker | dispatch=%.2fs | watch=%.2fs | "
                "download=%.2fs", dispatch_delay, watch_delay, download_delay)

    def can_send():
        return dispatch_limit is None or dispatched < dispatch_limit

    async def wait_for_work():
        try:
            await asyncio.wait_for(wake.wait(), timeout=min(2, max(0.01, interval)))
        except TimeoutError:
            pass
        wake.clear()

    def outstanding():
        return queue.watch_outstanding(download_enabled=download_enabled)

    async def dispatch_pending(page):
        nonlocal sending, dispatched, confirmed
        try:
            while can_send() and not paused.is_set():
                job = queue.claim(check=False, max_inflight=max_inflight)
                if job:
                    row = job[1]
                    # Reserve before yielding, including uncertain attempts.
                    dispatched += 1
                    ok = await dispatch_batch(queue, backend, page, project, row, delay)
                    confirmed += int(ok)
                    if ok:
                        logger.info("Review dispatch | %s | confermati=%d | tentativi=%d",
                                    row["name"], confirmed, dispatched)
                    else:
                        logger.warning("Review dispatch | %s | invio incerto, nessun reinvio",
                                       row["name"])
                    wake.set()
                    if can_send() and any(r["state"] == "PENDING" for r in queue.rows()):
                        await cooldown(dispatch_delay)
                    continue
                rows = queue.rows()
                if not any(r["state"] == "PENDING" for r in rows):
                    break
                if not outstanding() and not any(r["state"] == "DISPATCHING" for r in rows):
                    # Only manual blockers (for example an uncertain send with
                    # no URL) can hold the remaining finite generation slots.
                    logger.warning("Review dispatch | invii bloccati da stati da verificare")
                    break
                await wait_for_work()
        finally:
            sending -= 1
            wake.set()
            if not sending:
                logger.info("Review dispatch | fine invii | confermati=%d | tentativi=%d | "
                            "pendenti=%d", confirmed, dispatched,
                            queue.summary()["counts"].get("PENDING", 0))

    async def watch_pending(page):
        while not paused.is_set():
            job = queue.claim(dispatch=False, download_enabled=download_enabled)
            if job:
                await watch_batch(queue, backend, page, job[1], interval=interval,
                                  max_wait=max_wait, manager=manager)
                wake.set()
                if sending or outstanding() or (manager and manager.pending):
                    await cooldown(watch_delay)
                continue
            # Keep watchers alive during sends, transfers and scheduled retries.
            if not sending and not outstanding() and not (manager and manager.pending):
                return
            await wait_for_work()

    async def worker(page, index):
        nonlocal remaining
        try:
            if index < dedicated:
                await dispatch_pending(page)
            # Sender tabs become extra watchers only after their sending phase.
            await watch_pending(page)
        finally:
            remaining -= 1
            if not remaining and manager:
                manager.stop_after_queue()

    async def guarded(operation, *args):
        try:
            await operation(*args)
        except browser.ServicePaused as exc:
            paused.set()
            wake.set()
            logger.warning("Review automation | servizio sospeso: %s", exc)
            # Never keep sending or downloading through a service challenge.
            for task in tasks:
                if task is not asyncio.current_task() and not task.done():
                    task.cancel()

    async def monitor():
        previous = 0
        while any(not task.done() for task in tasks):
            reconcile(queue, downloads, pending_only=True)
            summary = queue.summary()
            done = summary["counts"].get("COLLECTED", 0)
            progress.advance(done - previous)
            previous = done
            states = " | ".join(f"{k}={v}" for k, v in summary["counts"].items())
            progress.set_activity(f"invii confermati={confirmed} | tentativi={dispatched} | {states}")
            wake.set()
            await asyncio.wait([task for task in tasks if not task.done()],
                               timeout=2, return_when=asyncio.FIRST_COMPLETED)

    progress.phase("Review automation | invio e raccolta", total=len(queue.rows()))
    tasks = [asyncio.create_task(guarded(worker, page, i)) for i, page in enumerate(pages)]
    if manager:
        tasks.extend(asyncio.create_task(guarded(manager.consume)) for _ in range(manager.workers))
    status = "failed"
    monitor_task = asyncio.create_task(monitor())
    try:
        done, _ = await asyncio.wait([*tasks, monitor_task], return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            if not task.cancelled():
                task.result()
        status = "paused" if paused.is_set() else "success"
    except asyncio.CancelledError:
        status = "cancelled"
        raise
    finally:
        for task in [*tasks, monitor_task]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, monitor_task, return_exceptions=True)
        queue.recover()
        if manager:
            manager.summary(status)
    reconcile(queue, downloads)
    return paused.is_set()


def finish_lot(queue, run, lot, *, ingest):
    """Only collect after every package has a structurally checked CSV."""
    result = queue.summary()
    if not result["total"] or result["counts"].get("COLLECTED", 0) != result["total"]:
        return result
    if ingest:
        validation = collect(run, lot=lot, ingest=False)
        result["validation"] = validation
        if not validation["errors"]:
            result["ingestion"] = collect(run, lot=lot, ingest=True)
    return result
