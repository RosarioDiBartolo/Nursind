"""Progress reporting while the extraction coordinator waits for workers."""

from concurrent.futures import FIRST_COMPLETED, Future, wait
from collections.abc import Iterable, Iterator
from datetime import timedelta
import logging
import time

logger = logging.getLogger(__name__)


def completed_with_progress(
    futures: Iterable[Future],
    *,
    stage: str,
    interval: float = 15.0,
) -> Iterator[Future]:
    pending = set(futures)
    started = time.monotonic()
    while pending:
        done, pending = wait(pending, timeout=interval, return_when=FIRST_COMPLETED)
        if not done:
            logger.info(
                "Waiting for %s: %s tasks outstanding (running or queued), %.0fs elapsed; "
                "no task completed in the last %.0fs",
                stage,
                len(pending),
                time.monotonic() - started,
                interval,
            )
        yield from done

def track_progress(items, *, total: int, stage: str, interval: float = 15.0):
    """Report work completed by the consumer, with a stage-local ETA."""
    started = last = time.monotonic()
    logger.info("%s | 0/%d", stage, total)
    for done, item in enumerate(items, 1):
        yield item
        now = time.monotonic()
        if done == total or now - last >= interval:
            elapsed = now - started
            remaining = elapsed * (total - done) / done
            logger.info(
                "%s | %d/%d (%.0f%%) | trascorso %s | stima residua fase %s",
                stage, done, total, 100 * done / total,
                timedelta(seconds=round(elapsed)), timedelta(seconds=round(remaining)),
            )
            last = now
