from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from core.drive.archive_cache import ArchiveCache


def test_concurrent_members_share_one_archive_download():
    cache = ArchiveCache(max_bytes=10)
    started = threading.Event()
    release = threading.Event()
    calls = []

    def load():
        calls.append("download")
        started.set()
        assert release.wait(3)
        return b"archive"

    with ThreadPoolExecutor(4) as pool:
        jobs = [pool.submit(cache.get, "zip", load) for _ in range(4)]
        try:
            assert started.wait(2)
        finally:
            release.set()
        assert [job.result(timeout=3) for job in jobs] == [b"archive"] * 4
    assert calls == ["download"]


def test_byte_budget_evicts_old_entries_and_does_not_retain_oversized_archives():
    cache = ArchiveCache(max_bytes=5)
    calls = []

    def get(key, data):
        def load():
            calls.append(key)
            return data
        return cache.get(key, load)

    assert get("a", b"123") == b"123"
    assert get("b", b"45") == b"45"
    assert get("a", b"123") == b"123"  # Make a most recently used.
    assert get("c", b"67") == b"67"  # Evict b.
    assert get("a", b"123") == b"123"
    assert get("b", b"45") == b"45"
    assert get("large", b"123456") == b"123456"
    assert get("large", b"123456") == b"123456"
    assert calls == ["a", "b", "c", "b", "large", "large"]


def test_failed_download_is_not_cached():
    cache = ArchiveCache()

    def fail():
        raise OSError("network")

    with pytest.raises(OSError, match="network"):
        cache.get("zip", fail)
    assert cache.get("zip", lambda: b"recovered") == b"recovered"
