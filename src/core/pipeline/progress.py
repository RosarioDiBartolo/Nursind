"""Shared, thread-safe operation heartbeat, including blocking I/O and worker waits."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from threading import Event, Lock, Thread
from time import monotonic
import logging

logger = logging.getLogger(__name__)
_current = ContextVar('operation_progress', default=None)
_compact = ContextVar('compact_progress', default=False)
_structured = ContextVar('structured_operation', default=False)


@contextmanager
def compact_progress():
    """Suppress internal per-page phases; an outer coordinator owns progress."""
    token = _compact.set(True)
    try:
        yield
    finally:
        _compact.reset(token)


@dataclass
class Operation:
    stage: str
    total: int | None = None
    started: float = field(default_factory=monotonic)
    done: int = 0
    status: str = 'success'
    details: str = ''
    activity: str = ""
    children: int = 0
    silent: bool = False
    lock: Lock = field(default_factory=Lock, repr=False)

    def phase(self, stage, *, total=None):
        """Set the actual current activity (including a known wait)."""
        with self.lock:
            self.stage = stage
            self.activity = ""
            self.total = total
            self.done = 0
            self.started = monotonic()
        if not self.silent:
            logger.info('%s | inizio%s', stage, f' | 0/{total}' if total is not None else '')

    def set_activity(self, activity):
        with self.lock:
            self.activity = activity

    def advance(self, count=1):
        with self.lock:
            self.done += count

    def finish(self, *, status=None, details=''):
        if status is not None:
            self.status = status
        self.details = details

    def message(self, *, estimate=True):
        with self.lock:
            now = monotonic()
            elapsed = now - self.started
            if self.total is None:
                count = f'{self.done} elaborati' if self.done else 'in corso, totale non determinato'
            else:
                pct = 100 * self.done / self.total if self.total else 100
                count = f'{self.done}/{self.total} ({pct:.0f}%)'
                # Avoid misleading ETA before enough measurements or on a stalled stage.
                if estimate and 2 <= self.done < self.total and elapsed >= 1:
                    count += f' | ETA indicativa {elapsed * (self.total - self.done) / self.done:.0f}s'
            return f'{self.stage} | {count} | trascorso {elapsed:.1f}s' + (f' | {self.activity}' if self.activity else '')


def current_operation():
    return _current.get()


@contextmanager
def progress_operation(stage, *, total=None, interval=15.0, quiet=False, emit=None):
    """Report a phase and guarantee periodic INFO while it is active.

    Nested phases have independent counters. Threads never touch business data.
    Quiet mode is for high-frequency HTTP operations: only long waits are logged.
    """
    if interval <= 0:
        raise ValueError('Progress interval must be positive')
    parent = _current.get()
    if _structured.get() or (_compact.get() and not stage.startswith('Workspace |')):
        op = Operation(stage,total,silent=True)
        token = _current.set(op)
        try:
            yield op
        finally:
            _current.reset(token)
        return
    if parent:
        with parent.lock:
            parent.children += 1
    op = Operation(stage, total)
    token = _current.set(op)
    stopped = Event()
    if emit:
        try:
            emit("inizio")
        except BaseException:
            _current.reset(token)
            if parent:
                with parent.lock:
                    parent.children -= 1
            raise
    elif not quiet:
        logger.info('%s | inizio', op.message())
    started = monotonic()

    def heartbeat():
        previous = 0
        while not stopped.wait(interval):
            if emit:
                try:
                    emit("heartbeat")
                except OSError:
                    logger.error("%s | pubblicazione heartbeat non riuscita", stage)
                continue
            with op.lock:
                done = op.done
                if op.children:
                    continue
            # Do not claim a blocked operation has made progress.
            logger.info('%s | heartbeat | %s', op.message(estimate=done != previous),
                        'avanzamento rilevato' if done != previous else 'nessun elemento completato nell’ultimo intervallo; operazione ancora in corso')
            previous = done

    # Only the innermost active phase emits a heartbeat.
    worker = Thread(target=heartbeat, name='nursind-progress', daemon=True)
    worker.start()
    structured = _structured.set(bool(emit) or _structured.get())
    try:
        yield op
    except BaseException as exc:
        op.status = 'cancelled' if isinstance(exc, (KeyboardInterrupt, GeneratorExit)) else 'failed'
        op.details = type(exc).__name__
        raise
    finally:
        stopped.set()
        worker.join()
        _structured.reset(structured)
        _current.reset(token)
        if parent:
            with parent.lock:
                parent.children -= 1
                if op.status == 'partial' and parent.status == 'success':
                    parent.status = 'partial'
        level = logging.ERROR if op.status == 'failed' else logging.WARNING if op.status != 'success' else logging.INFO
        if emit:
            emit("fine", op.status)
        elif not quiet or op.status != 'success' or monotonic() - started >= interval:
            logger.log(level, '%s | fine | stato=%s | durata %.1fs | %s', stage, op.status,
                       monotonic() - started, op.details or op.message())


def has_stage_monitor():
    return _structured.get()
