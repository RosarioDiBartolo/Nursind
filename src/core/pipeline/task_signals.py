"""Worker signals consumed by the coordinator. Signals contain no result payloads."""

from contextvars import ContextVar
from contextlib import contextmanager
from time import monotonic

_signal = ContextVar("worker_progress", default=None)
_wait = ContextVar("worker_wait", default="worker")
_process_events = None


def init_process_signals(events, initialize, *args):
    global _process_events
    _process_events = events
    initialize(*args)


def signal(action, value):
    current = _signal.get()
    if current is not None:
        events, key = current
        events.put((action, key, value, monotonic()))


def run_signalled(events, key, group, resource, function, args, kwargs):
    events = _process_events if events is None else events
    token = _signal.set((events, key))
    try:
        signal("start", (group, resource, "worker"))
        return function(*args, **kwargs)
    finally:
        signal("stop", None)
        _signal.reset(token)


@contextmanager
def waiting(reason):
    prior = _wait.get()
    token = _wait.set(reason)
    try:
        signal("wait", reason)
        yield
    finally:
        signal("wait", prior)
        _wait.reset(token)


def is_signalled():
    return _signal.get() is not None
