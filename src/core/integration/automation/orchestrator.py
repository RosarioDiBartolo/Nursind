"""Bounded browser work and a separate local collection phase."""
import asyncio
import logging
import time

from core.integration.automation import browser
from core.integration.automation.dispatcher import dispatch_batch
from core.integration.automation.download_manager import DownloadManager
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

    manager = DownloadManager(queue, backend, pages[0], downloads, wake) if download_enabled else None
    dedicated = len(pages) - 1 if reuse_tabs and dispatch_limit != 0 else 0
    sending = dedicated
    confirmed = 0
    if dedicated:
        logger.info("Review automation | invio prioritario | dispatcher=%d | watcher=1 | "
                    "max_inflight=%d | limite=%s", dedicated, max_inflight,
                    dispatch_limit if dispatch_limit is not None else "intero lotto")

    def can_send():
        return dispatch_limit is None or dispatched < dispatch_limit

    async def wait_for_work():
        try:
            await asyncio.wait_for(wake.wait(), timeout=2)
        except TimeoutError:
            pass
        wake.clear()

    async def submit(page, row):
        nonlocal dispatched, confirmed
        # Reserve the attempt before yielding, even if confirmation later fails.
        dispatched += 1
        ok = await dispatch_batch(queue, backend, page, project, row, delay)
        confirmed += int(ok)
        if ok:
            logger.info("Review dispatch | %s | confermati=%d | tentativi=%d",
                        row["name"], confirmed, dispatched)
        else:
            logger.warning("Review dispatch | %s | invio incerto, nessun reinvio", row["name"])
        wake.set()
        return ok

    async def dispatch_pending(page):
        nonlocal sending
        try:
            while can_send() and not paused.is_set():
                job = queue.claim(check=False, max_inflight=max_inflight)
                if job:
                    await submit(page, job[1])
                    continue
                counts = queue.summary()["counts"]
                if not counts.get("PENDING") or counts.get("UNCERTAIN", 0) >= max_inflight:
                    break
                # Only the watcher and download workers can release a busy slot.
                await wait_for_work()
        finally:
            sending -= 1
            wake.set()
            if not sending:
                logger.info("Review dispatch | fine invii | confermati=%d | tentativi=%d | "
                            "pendenti=%d", confirmed, dispatched,
                            queue.summary()["counts"].get("PENDING", 0))

    async def check(page, row):
        return await watch_batch(queue, backend, page, row, interval=interval, max_wait=max_wait,
                                 manager=manager, retry_started=retry_started)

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
            result = await check(page, row)
            if result != "RUNNING":
                return

    async def worker(page, index):
        if index < dedicated:
            await dispatch_pending(page)
        # Dedicated senders join the watcher pool only after their sending phase.
        while not paused.is_set():
            dispatch = not dedicated and can_send()
            job = queue.claim(max_inflight=max_inflight, dispatch=dispatch,
                              check=not (reuse_tabs and dispatch), only=scope)
            if job is None and reuse_tabs and dispatch:
                # With only one tab, fill the window before polling due chats.
                job = queue.claim(dispatch=False, only=scope)
            if job is None:
                rows = queue.rows()
                active = any(r["state"] in ("RUNNING", "CHECKING", "DISPATCHING")
                             and (scope is None or r["batch_id"] in scope) for r in rows)
                waiting_for_slot = (manager and manager.pending and dispatch
                                    and any(r["state"] == "PENDING" for r in rows))
                if not sending and not active and not waiting_for_slot:
                    # Remaining pending work is blocked by an uncertain
                    # submission or the configured in-flight limit.
                    return
                await wait_for_work()
                continue
            action, row = job
            if action == "dispatch":
                ok = await submit(page, row)
                if ok and not reuse_tabs:
                    await hold(page, row["batch_id"])
            else:
                result = await check(page, row)
                if result == "RUNNING" and not reuse_tabs:
                    await hold(page, row["batch_id"])
            wake.set()

    async def guarded(operation, *args):
        try:
            await operation(*args)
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
            states = " | ".join(f"{k}={v}" for k, v in summary["counts"].items())
            progress.set_activity(f"invii confermati={confirmed} | tentativi={dispatched} | {states}")
            await asyncio.wait([task for task in tasks if not task.done()],
                               timeout=2, return_when=asyncio.FIRST_COMPLETED)

    if download_enabled and not retry_downloads:
        resumed = queue.resume_ready()
        if resumed:
            logger.info("Review automation | batch READY da acquisire=%d", resumed)
    progress.phase("Review automation | invio e raccolta", total=len(queue.rows()))
    remaining = len(pages)

    async def producer(page, index):
        nonlocal remaining
        try:
            await guarded(worker, page, index)
        finally:
            remaining -= 1
            if not remaining and manager:
                manager.stop_after_queue()

    tasks = [asyncio.create_task(producer(page, i)) for i, page in enumerate(pages)]
    if manager:
        tasks.extend(asyncio.create_task(guarded(manager.consume)) for _ in range(manager.workers))
    status = "failed"
    monitor_task = asyncio.create_task(monitor(tasks))
    try:
        # Propagate unexpected worker and monitor failures, rather than silently
        # leaving the coordinator waiting for a stopped task.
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
