"""Conservative local pacing for explicitly authorized browser operations."""
import asyncio
import math
from contextlib import contextmanager
from contextvars import ContextVar


def validate_delay(value):
    if not math.isfinite(value) or value < 0:
        raise ValueError("Delay must be finite and non-negative")
    return value


async def cooldown(seconds):
    if seconds:
        await asyncio.sleep(seconds)


class NavigationPacer:
    """Space explicit navigation starts across all tabs in one coordinator."""

    def __init__(self, seconds):
        self.seconds = validate_delay(seconds)
        self.lock = asyncio.Lock()
        self.next_start = None

    async def wait(self):
        if not self.seconds:
            return
        clock = asyncio.get_running_loop().time
        async with self.lock:
            if self.next_start is not None:
                await cooldown(max(0, self.next_start - clock()))
            self.next_start = clock() + self.seconds


_navigation_pacer = ContextVar("review_navigation_pacer", default=None)


@contextmanager
def navigation_pacing(seconds):
    token = _navigation_pacer.set(NavigationPacer(seconds))
    try:
        yield
    finally:
        _navigation_pacer.reset(token)


async def wait_navigation_slot():
    pacer = _navigation_pacer.get()
    if pacer is not None:
        await pacer.wait()
