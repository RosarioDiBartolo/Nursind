"""Byte-bounded archive reuse with one download per concurrent cache miss."""

from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import Future
import threading


class ArchiveCache:
    def __init__(self, max_bytes: int = 256 * 1024 * 1024):
        self.max_bytes = max(0, max_bytes)
        self._entries: OrderedDict[str, bytes] = OrderedDict()
        self._size = 0
        self._pending: dict[str, Future] = {}
        self._lock = threading.Lock()

    def get(self, key: str, load: Callable[[], bytes]) -> bytes:
        with self._lock:
            if key in self._entries:
                self._entries.move_to_end(key)
                return self._entries[key]
            future = self._pending.get(key)
            owner = future is None
            if owner:
                future = Future()
                self._pending[key] = future
        assert future is not None
        if not owner:
            return future.result()
        try:
            data = load()
            with self._lock:
                if len(data) <= self.max_bytes:
                    while self._entries and self._size + len(data) > self.max_bytes:
                        _, evicted = self._entries.popitem(last=False)
                        self._size -= len(evicted)
                    self._entries[key] = data
                    self._size += len(data)
            future.set_result(data)
            return data
        except BaseException as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                self._pending.pop(key, None)
