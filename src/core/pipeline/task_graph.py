"""Small bounded DAG executor with persistent, content-validated task reuse."""

from dataclasses import dataclass, field
from graphlib import TopologicalSorter
import logging
import time
from collections.abc import Callable

from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_signals import run_signalled

logger = logging.getLogger(__name__)
TERMINAL = {"completed", "partial", "failed", "blocked", "interrupted"}


@dataclass
class Task:
    key: str
    kind: str
    function: Callable
    args: tuple = ()
    resource: str = "cpu"
    dependencies: tuple[str, ...] = ()
    identity: object = None
    cacheable: bool = True
    allow_failed_dependencies: bool = False
    with_dependencies: bool = False
    group: str = ""


@dataclass
class TaskGraph:
    store: object
    executors: dict
    limits: dict
    monitor: object = None
    tasks: dict = field(default_factory=dict)
    states: dict = field(default_factory=dict)
    results: dict = field(default_factory=dict)
    futures: dict = field(default_factory=dict)
    started_at: dict = field(default_factory=dict)
    metrics: dict = field(default_factory=lambda: {
        "tasks_executed": 0, "tasks_reused": 0, "tasks_failed": 0,
        "peak_cpu_tasks": 0, "peak_io_tasks": 0,
    })

    def add(self, tasks):
        candidate = {**self.tasks}
        for task in tasks:
            if task.key in candidate:
                raise ValueError(f"Duplicate task: {task.key}")
            candidate[task.key] = task
        if any(dep not in candidate for task in candidate.values() for dep in task.dependencies):
            raise ValueError("Unknown task dependency")
        TopologicalSorter({key: task.dependencies for key, task in candidate.items()}).prepare()
        self.tasks = candidate

    def submit_ready(self):
        counts = {resource: 0 for resource in self.executors}
        for key in self.futures.values():
            counts[self.tasks[key].resource] += 1
        changed = False
        group_positions = {}
        ordered = []
        for key, task in self.tasks.items():
            if key in self.states:
                continue
            group = (task.resource, task.group)
            position = group_positions.get(group, 0)
            group_positions[group] = position + 1
            priority = {"acquire": 0, "inspect": 0, "assemble": 1}.get(task.kind, 2)
            ordered.append((priority, position, key, task))
        # Interleave ready page ranges from different documents; prioritize short
        # inspection/publication tasks so a large PDF cannot monopolize the queue.
        ordered.sort(key=lambda item: item[:2])
        for _, _, key, task in ordered:
            if key in self.states or not all(self.states.get(dep) in TERMINAL
                                            for dep in task.dependencies):
                continue
            # Do not repeatedly hash dependencies and validate disk caches for
            # tasks that cannot be dispatched until a resource slot is free.
            if counts[task.resource] >= self.limits[task.resource]:
                continue
            dependencies = {dep: self.results[dep] for dep in task.dependencies}
            inputs = fingerprint([task.identity, dependencies])
            if not task.allow_failed_dependencies and any(
                self.states[dep] not in {"completed", "partial"} for dep in task.dependencies
            ):
                self.store.start(task, inputs)
                self.states[key] = "blocked"
                self.results[key] = {"error": "dependency_failed"}
                self.store.finish(key, "blocked", self.results[key])
                changed = True
                continue
            cached = self.store.cached(key, inputs) if task.cacheable else None
            if cached is not None:
                self.states[key], self.results[key] = "completed", cached
                self.metrics["tasks_reused"] += 1
                if "pages_executed" in cached:
                    self.metrics["pages_reused"] = self.metrics.get("pages_reused", 0) + len(
                        cached.get("artifacts", []))
                    self.metrics["ocr_pages_reused"] = self.metrics.get("ocr_pages_reused", 0) + (
                        cached.get("ocr_pages_executed", 0) + cached.get("ocr_pages_reused", 0))
                if self.monitor is not None and task.kind == "extract_pages":
                    self.monitor.update(pages={"reused": len(cached.get("artifacts", []))})
                changed = True
                continue
            self.store.start(task, inputs)
            kwargs = {"dependencies": dependencies} if task.with_dependencies else {}
            try:
                executor = self.executors[task.resource]
                if self.monitor is None:
                    future = executor.submit(task.function, *task.args, **kwargs)
                else:
                    events = self.monitor.events if task.resource == "io" else None
                    future = executor.submit(run_signalled, events, key, task.group,
                                             task.resource, task.function, task.args, kwargs)
            except Exception as exc:
                self._finish(key, {"error": f"{type(exc).__name__}: {exc}"}, "failed")
                changed = True
                continue
            self.futures[future] = key
            self.started_at[future] = time.monotonic()
            self.states[key] = "running"
            counts[task.resource] += 1
            metric = f"peak_{task.resource}_tasks"
            self.metrics[metric] = max(self.metrics.get(metric, 0), counts[task.resource])
            changed = True
        if self.monitor is not None:
            self.monitor.slots(tasks=set(self.futures.values()), **counts)
        return changed

    def _finish(self, key, result, state):
        self.store.finish(key, state, result)
        self.states[key], self.results[key] = state, result
        self.metrics["tasks_executed"] += 1
        if self.tasks[key].kind == "extract_pages" and state in {"completed", "partial", "failed"}:
            self.metrics["extract_page_ranges_executed"] = self.metrics.get("extract_page_ranges_executed", 0) + 1
        self.metrics["tasks_failed"] += int(state == "failed")
        for metric in ("pages_executed", "pages_reused", "ocr_pages_executed", "ocr_pages_reused"):
            self.metrics[metric] = self.metrics.get(metric, 0) + result.get(metric, 0)

    def collect(self, future):
        key = self.futures.pop(future)
        started = self.started_at.pop(future, None)
        try:
            result = future.result()
            state = result.get("task_state", "completed")
            if state not in {"completed", "partial", "failed"}:
                raise ValueError(f"Invalid task state: {state}")
        except Exception as exc:
            result, state = {"error": f"{type(exc).__name__}: {exc}"}, "failed"
        self._finish(key, result, state)
        if self.monitor is not None:
            self.refresh_slots()
        elapsed = time.monotonic() - started if started is not None else 0.0
        logger.debug("Task %s: %s | wall=%.2fs | pages executed=%s reused=%s",
                    self.tasks[key].kind, state, elapsed,
                    result.get("pages_executed", 0), result.get("pages_reused", 0))

    def refresh_slots(self):
        counts = dict.fromkeys(self.limits, 0)
        for key in self.futures.values():
            counts[self.tasks[key].resource] += 1
        self.monitor.slots(tasks=set(self.futures.values()), **counts)

    def interrupt(self):
        # Running processes finish their atomic checkpoints; no dependent task starts.
        for future in list(self.futures):
            if future.cancel():
                key = self.futures.pop(future)
                self.started_at.pop(future, None)
                self._finish(key, {"error": "interrupted"}, "interrupted")
        if self.monitor is not None:
            self.refresh_slots()
        started = time.monotonic()
        from core.pipeline.completion import completed_with_progress
        for future in completed_with_progress(list(self.futures), stage="task shutdown"):
            self.collect(future)
        logger.info("Running tasks drained in %.1fs", time.monotonic() - started)

    def forget(self, keys):
        for key in keys:
            self.tasks.pop(key, None)
            self.states.pop(key, None)
            self.results.pop(key, None)
