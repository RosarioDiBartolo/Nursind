"""Coordinator-owned counters and a single presentation of each snapshot."""

from collections import Counter, deque
from contextlib import contextmanager
from datetime import datetime, timezone
from queue import Empty
from threading import RLock
from time import monotonic
from uuid import uuid4

from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation
from core.pipeline.progress_view import ProgressView

HEARTBEAT_SECONDS = 14.5  # Leave room for scheduler and publication latency.


class Rate:
    def __init__(self):
        self.samples = deque(maxlen=32)

    def add(self, now, count):
        if self.samples:
            now = max(now, self.samples[-1][0])
        if len(self.samples) >= 2 and now - self.samples[-2][0] < .25:
            self.samples[-1] = now, count
        else:
            self.samples.append((now, count))

    def measure(self, now, interval, *, minimum=3):
        if not self.samples:
            return None, None
        last, count = self.samples[-1]
        age = now - last
        first, initial = self.samples[0]
        if len(self.samples) < minimum or last - first < 1 or age >= interval:
            return age, None
        return age, (count - initial) / (last - first)


class StageMonitor:
    def __init__(self, step, lot, root, *, interval=HEARTBEAT_SECONDS, clock=monotonic):
        self.step, self.lot = step, lot
        self.invocation = uuid4().hex
        self.path = root / step / "progress.json"
        self.interval, self.clock = interval, clock
        self.started = clock()
        self.phase_started = self.started
        self.lock = RLock()
        self.total = self.coverage_total = self.available = None
        self.outcomes, self.pages = Counter(), Counter()
        self.document_outcomes = {}
        self.downloads = 0
        self.running, self.assigned, self.limits = {}, {}, {}
        self.assigned_tasks = None
        self.retries = self.transferred = 0
        self.retry_waiting = set()
        self.document_rate, self.page_rate, self.byte_rate = Rate(), Rate(), Rate()
        self.events = None
        self.phase = "preparazione"
        self.wait = None
        self.report = None
        self.view = ProgressView()

    def phase_changed(self, phase, *, wait=None):
        with self.lock:
            self.phase, self.wait = phase, wait
            self.phase_started = self.clock()
        self.emit("phase")

    def plan(self, total, coverage_total, available, **limits):
        with self.lock:
            self.total, self.coverage_total, self.available = total, coverage_total, available
            self.limits = limits

    def seed(self, **outcomes):
        with self.lock:
            self.outcomes.update(outcomes)

    def retry_pending(self, key):
        with self.lock:
            self.drain()
            self.retry_waiting.add(key)

    def update(self, *, outcome=None, count=1, pages=None, retry=0, available=0, at=None):
        with self.lock:
            now = self.clock() if at is None else at
            if outcome and count:
                self.outcomes[outcome] += count
                self.document_rate.add(now, self.outcomes.total())
            if pages and sum(pages.values()):
                self.pages.update(pages)
                self.page_rate.add(now, self.pages.total())
            self.retries += retry
            if self.available is not None:
                self.available += available

    def document(self, key, outcome, *, available=0):
        with self.lock:
            self.drain()
            previous = self.document_outcomes.get(key)
            self.document_outcomes[key] = outcome
            if previous is None:
                self.update(outcome=outcome, available=available)
            else:
                self.outcomes[previous] -= 1
                self.outcomes[outcome] += 1
                self.update(available=available)

    def drain(self, *, until_sentinel=False):
        if self.events is None:
            return
        while True:
            try:
                event = self.events.get(timeout=5) if until_sentinel else self.events.get_nowait()
            except Empty:
                if until_sentinel:
                    raise RuntimeError("Progress signal queue did not drain")
                return
            if event is None:
                return
            action, key, payload, at = event
            if action == "start":
                self.running[key] = payload
            elif action == "stop":
                self.running.pop(key, None)
            elif action == "page":
                self.update(pages={payload: 1}, at=at)
            elif action == "retry":
                self.retry_waiting.discard(key)
                self.retries += 1
            elif action == "download":
                self.downloads += 1
            elif action == "bytes":
                self.transferred += payload
                self.byte_rate.add(at, self.transferred)
            elif action == "wait":
                if key in self.running:
                    group, resource, _ = self.running[key]
                    self.running[key] = group, resource, payload

    @contextmanager
    def processing(self, key, *, wait):
        # Synchronous coordinator work, before the executor is started.
        with self.lock:
            self.running[key] = (key, "io", wait)
            self.assigned["io"] = 1
        try:
            yield
        finally:
            with self.lock:
                self.running.pop(key, None)
                self.assigned["io"] = 0

    def slots(self, *, tasks=None, **assigned):
        with self.lock:
            self.assigned = assigned
            self.assigned_tasks = tasks

    def snapshot(self, status="running"):
        with self.lock:
            self.drain()
            now = self.clock()
            completed = self.outcomes.total()
            running = [task for key, task in self.running.items()
                       if self.assigned_tasks is None or key in self.assigned_tasks] if status == "running" else []
            active = len({group for group, _, _ in running})
            remaining = None if self.total is None else self.total - completed
            age, rate = self.document_rate.measure(now, self.interval)
            page_age, _ = self.page_rate.measure(now, self.interval)
            byte_age, byte_rate = self.byte_rate.measure(now, self.interval, minimum=2)
            waits = Counter(wait for _, _, wait in running if wait)
            if self.wait:
                waits[self.wait] += 1
            if self.retry_waiting and status == "running":
                waits["retry"] = len(self.retry_waiting)
            return dict(
                version=1, step=self.step, lot=self.lot, phase=self.phase, status=status,
                invocation=self.invocation, updated_at=datetime.now(timezone.utc).isoformat(),
                elapsed_seconds=round(now - self.started, 3),
                phase_elapsed_seconds=round(now - self.phase_started, 3), report=self.report,
                documents=dict(total=self.total, completed=completed, active=active,
                               queued=None if remaining is None else remaining - active,
                               percent=round(100 * completed / self.total, 2) if self.total else None,
                               **{name: self.outcomes[name] for name in
                                  ("new", "reused", "skipped", "partial", "failed")}),
                coverage=dict(available=self.available, total=self.coverage_total),
                retry_attempts=self.retries, pages={name: self.pages[name] for name in
                                                  ("native", "ocr", "reused", "failed", "blank")},
                slots={name: dict(assigned=self.assigned.get(name, 0), limit=limit)
                       for name, limit in self.limits.items()},
                waits=dict(waits), last_document_seconds=age, last_page_seconds=page_age,
                documents_per_minute=rate * 60 if rate else None,
                eta_seconds=remaining / rate if remaining and rate and status == "running" else None,
                downloads=self.downloads, bytes_transferred=self.transferred, bytes_per_second=byte_rate,
                last_transfer_seconds=byte_age,
            )

    def emit(self, event, status="running"):
        with self.lock:
            snapshot = self.snapshot(status)
            write_json(str(self.path), snapshot)
            self.view.emit(snapshot, event, self.path)

    def finish(self, report):
        with self.lock:
            self.report = report.get("report") or report.get("outputs", {}).get("report_json")
        return {"ok": "success", "interrupted": "cancelled"}.get(report["status"], "partial")


@contextmanager
def monitor_stage(step, lot, root, *, interval=None):
    interval = HEARTBEAT_SECONDS if interval is None else interval
    monitor = StageMonitor(step, lot, root, interval=interval)
    with progress_operation(step, interval=interval, emit=monitor.emit) as operation:
        yield monitor, operation
