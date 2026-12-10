"""Independent CSV consumers. Only the coordinator event loop touches SQLite."""
import asyncio
import logging
import time
from pathlib import Path

from core.integration.automation.browser import ServicePaused
from core.integration.automation.downloads import wait_for_local_csv
from core.integration.automation.pacing import cooldown, validate_delay

logger = logging.getLogger(__name__)


class DownloadManager:
    def __init__(self, queue, backend, anchor, downloads, wake, *, workers=2, interval=60,
                 download_delay=0):
        if workers < 1 or interval <= 0:
            raise ValueError("Invalid download worker count or retry interval")
        self.workers = workers
        self.interval = interval
        self.download_delay = validate_delay(download_delay)
        self.queue = queue
        self.backend = backend
        self.anchor = anchor
        self.downloads = downloads
        self.wake = wake
        self.jobs = asyncio.Queue()
        self.pending = set()
        self.started = time.monotonic()
        self.collected = self.failed = self.manual = 0
        logger.info("Review download | avvio | worker=%d | db=%s", self.workers, queue.path)

    def enqueue(self, row):
        key = row["batch_id"]
        if key in self.pending:
            return
        self.queue.mark(key, "DOWNLOAD_QUEUED")
        self.pending.add(key)
        self.jobs.put_nowait(row)
        logger.info("Review download | %s | in coda=%d", row["name"], self.jobs.qsize())

    def stop_after_queue(self):
        for _ in range(self.workers):
            self.jobs.put_nowait(None)

    async def consume(self):
        completed = False
        while True:
            row = await self.jobs.get()
            try:
                if row is None:
                    return
                if completed:
                    await cooldown(self.download_delay)
                await self.acquire(row)
                self.pending.remove(row["batch_id"])
                self.wake.set()
                completed = True
            finally:
                self.jobs.task_done()

    async def acquire(self, row):
        key = row["batch_id"]
        self.queue.mark(key, "DOWNLOADING")
        logger.info("Review download | %s | acquisizione CSV", row["name"])
        phase = "cartella"
        try:
            directory = Path(self.downloads)
            if not directory.is_dir():
                raise FileNotFoundError("Cartella download inesistente")
            source = directory / Path(row["csv_path"]).name
            phase = "apertura chat o visualizzatore"
            async with self.backend.download_tab(self.anchor, row, source) as started:
                if started:
                    logger.info("Review download | %s | attesa file stabile", row["name"])
                    phase = "attesa o pubblicazione CSV"
                    count = await wait_for_local_csv(directory, row["csv_path"], row["zip_path"])
        except ServicePaused:
            raise
        except Exception as exc:
            delay = self.queue.schedule_retry(key, error=f"download:{type(exc).__name__}",
                                              interval=self.interval)
            self.failed += 1
            logger.warning("Review download | %s | fallito | fase=%s | %s | retry=%.1fs",
                           row["name"], phase, type(exc).__name__, delay)
            return
        if not started:
            delay = self.queue.schedule_retry(key, state="READY",
                                              error="download:manual_required",
                                              interval=self.interval)
            self.manual += 1
            logger.warning("Review download | %s | controllo da ripetere o download manuale | "
                           "retry=%.1fs", row["name"], delay)
            return
        self.queue.mark(key, "COLLECTED")
        self.collected += 1
        logger.info("Review download | %s | pubblicato | righe=%d | %s",
                    row["name"], count, row["csv_path"])

    def summary(self, status):
        if status == "success" and (self.pending or any(
                row["state"] != "COLLECTED" and (row["error"] or "").startswith("download:")
                for row in self.queue.rows())):
            status = "partial"
        logger.info("Review download | fine | stato=%s | acquisiti=%d | falliti=%d | "
                    "manuali=%d | pendenti=%d | durata=%.1fs | db=%s", status,
                    self.collected, self.failed, self.manual, len(self.pending),
                    time.monotonic() - self.started, self.queue.path)
