"""Bounded browser work and a separate local collection phase."""
import asyncio
import logging
import time

from core.integration.automation import browser
from core.integration.automation.dispatcher import dispatch_batch
from core.integration.automation.downloads import reconcile
from core.integration.automation.watcher import watch_batch
from core.integration.distributed import collect

logger = logging.getLogger(__name__)


async def operate(queue, pages, *, project, downloads, delay, interval, max_wait,
                  max_inflight, reuse_tabs, download_enabled, progress, backend=browser,
                  dispatch_limit=None, retry_downloads=False):
    """One coroutine per tab; no model calls for scheduling or waiting."""
    paused = asyncio.Event()
    wake = asyncio.Event()
    dispatched = 0
    if dispatch_limit is not None and dispatch_limit < 0:
        raise ValueError("dispatch_limit must be non-negative")
    if retry_downloads and not download_enabled:
        raise ValueError("Il recupero richiede download autorizzato")
    retry_started = time.time() if retry_downloads else None
    scope = queue.resume_failed_downloads() if retry_downloads else None
    if retry_downloads:
        dispatch_limit = 0
        logger.info("Review automation | recupero download | batch=%d | nuovi invii=0", len(scope))

    async def hold(page, key):
        # In conservative mode the tab retains the generation until completion.
        # CHECKING reserves the row even while waiting; recovery releases it.
        while not paused.is_set():
            row = next(r for r in queue.rows() if r["batch_id"] == key)
            if row["state"] != "RUNNING":
                return
            due = row["next_check_at"] or time.time()
            queue.mark(key, "CHECKING", next_check=due)
            try:
                await asyncio.wait_for(paused.wait(), timeout=max(0, due - time.time()))
                return
            except TimeoutError:
                pass
            result = await watch_batch(queue, backend, page, row, interval=interval,
                                       max_wait=max_wait, download_enabled=download_enabled, downloads=downloads,
                                               retry_started=retry_started)
            if result != "RUNNING":
                return

    async def worker(page):
        nonlocal dispatched
        try:
            while not paused.is_set():
                # All synchronous DB operations run on the coordinator event loop.
                job = queue.claim(max_inflight=max_inflight,
                                  dispatch=dispatch_limit is None or dispatched < dispatch_limit,
                                  only=scope)
                if job is None:
                    rows = queue.rows()
                    active = any(r["state"] in ("RUNNING", "CHECKING", "DISPATCHING")
                                 and (scope is None or r["batch_id"] in scope) for r in rows)
                    if not active:
                        # Remaining pending work is blocked by an uncertain
                        # submission or the configured in-flight limit.
                        return
                    try:
                        await asyncio.wait_for(wake.wait(), timeout=2)
                    except TimeoutError:
                        pass
                    wake.clear()
                    continue
                action, row = job
                if action == "dispatch":
                    # Count the claim before awaiting: failures may have sent a turn.
                    dispatched += 1
                    ok = await dispatch_batch(queue, backend, page, project, row, delay)
                    if ok and not reuse_tabs:
                        await hold(page, row["batch_id"])
                else:
                    result = await watch_batch(queue, backend, page, row, interval=interval,
                                               max_wait=max_wait, download_enabled=download_enabled, downloads=downloads,
                                               retry_started=retry_started)
                    if result == "RUNNING" and not reuse_tabs:
                        await hold(page, row["batch_id"])
                wake.set()
        except browser.ServicePaused as exc:
            paused.set()
            wake.set()
            logger.warning("Review automation | servizio sospeso: %s", exc)
            # Other tabs must not continue submitting after a service challenge.
            for task in tasks:
                if task is not asyncio.current_task() and not task.done():
                    task.cancel()

    async def monitor(tasks):
        previous = 0
        while any(not task.done() for task in tasks):
            reconcile(queue, downloads, pending_only=True)
            summary = queue.summary()
            done = summary["counts"].get("COLLECTED", 0)
            progress.advance(done - previous)
            previous = done
            progress.set_activity(" | ".join(f"{k}={v}" for k, v in summary["counts"].items()))
            await asyncio.sleep(2)

    if download_enabled and not retry_downloads:
        resumed = queue.resume_ready()
        if resumed:
            logger.info("Review automation | batch READY da acquisire=%d", resumed)
    progress.phase("Review automation | invio e raccolta", total=len(queue.rows()))
    tasks = [asyncio.create_task(worker(page)) for page in pages]
    monitor_task = asyncio.create_task(monitor(tasks))
    try:
        # Propagate unexpected worker and monitor failures, rather than silently
        # leaving the coordinator waiting for a stopped task.
        done, _ = await asyncio.wait([*tasks, monitor_task], return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            if not task.cancelled():
                task.result()
    finally:
        for task in [*tasks, monitor_task]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, monitor_task, return_exceptions=True)
        queue.recover()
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
