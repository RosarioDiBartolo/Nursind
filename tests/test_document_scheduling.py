"""Concurrency regressions: bounded buffers, progress and source attribution."""

from concurrent.futures import ThreadPoolExecutor
import threading
import time

import pytest

from core.documents import scheduling
from core.documents.options import ExtractDocumentsFromIndexOptions


def results(docs, downloads, extracts, **kwargs):
    return scheduling.document_results(
        docs,
        download_pool=downloads,
        extract_pool=extracts,
        download_futures={},
        extract_futures={},
        download_workers=3,
        max_in_flight=2,
        creds=None,
        stop_event=threading.Event(),
        options=ExtractDocumentsFromIndexOptions(out="unused", index="", included="", excluded=""),
        **kwargs,
    )


def test_slow_extraction_bounds_downloads_and_releases_completed_buffers(monkeypatch):
    import weakref

    release = threading.Event()
    saturated = threading.Event()
    lock = threading.Lock()
    reads = []
    references = []

    class TrackedDownloads(ThreadPoolExecutor):
        def submit(self, *args, **kwargs):
            future = super().submit(*args, **kwargs)
            references.append(weakref.ref(future))
            return future

    def download(_creds, doc, *_args):
        with lock:
            reads.append(doc["file_id"])
            if len(reads) == 5:  # Two extraction slots plus three download slots.
                saturated.set()
        return {"status": "success", "doc": doc, "data": b"x" * 100_000}

    def extract(_data, doc, *_args):
        assert release.wait(5)
        return {"status": "success", "file_id": doc["file_id"]}

    monkeypatch.setattr(scheduling, "download_pdf_bytes", download)
    monkeypatch.setattr(scheduling, "extract_and_write", extract)
    docs = [{"file_id": str(i)} for i in range(40)]
    with TrackedDownloads(3) as downloads, ThreadPoolExecutor(2) as extracts:
        with ThreadPoolExecutor(1) as coordinator:
            job = coordinator.submit(lambda: list(results(docs, downloads, extracts)))
            try:
                assert saturated.wait(3)
                time.sleep(0.05)
                assert len(reads) == 5
                # Transferred documents are not retained in a lifetime-long future list.
                assert sum(ref() is not None for ref in references) <= 3
            finally:
                release.set()
            output = job.result(timeout=5)
    assert sorted(item["file_id"] for item in output) == sorted(doc["file_id"] for doc in docs)
    assert all(ref() is None for ref in references)


def test_finished_extraction_is_reported_while_another_download_is_blocked(monkeypatch):
    release = threading.Event()

    def download(_creds, doc, *_args):
        if doc["file_id"] == "slow":
            assert release.wait(5)
        return {"status": "success", "doc": doc, "data": b"pdf"}

    monkeypatch.setattr(scheduling, "download_pdf_bytes", download)
    monkeypatch.setattr(scheduling, "extract_and_write",
                        lambda _data, doc, *_: {"status": "success", "file_id": doc["file_id"]})
    with ThreadPoolExecutor(3) as downloads, ThreadPoolExecutor(2) as extracts:
        iterator = results([{"file_id": "fast"}, {"file_id": "slow"}], downloads, extracts)
        with ThreadPoolExecutor(1) as coordinator:
            job = coordinator.submit(next, iterator)
            try:
                assert job.result(timeout=2)["file_id"] == "fast"
            finally:
                release.set()
        assert [item["file_id"] for item in iterator] == ["slow"]


@pytest.mark.parametrize("stage", ["download", "extract"])
def test_worker_exception_keeps_source_identity_and_other_documents_continue(monkeypatch, stage):
    def download(_creds, doc, *_args):
        if stage == "download" and doc["file_id"] == "bad":
            raise OSError("unavailable")
        return {"status": "success", "doc": doc, "data": b"pdf"}

    def extract(_data, doc, *_args):
        if stage == "extract" and doc["file_id"] == "bad":
            raise ValueError("invalid PDF")
        return {"status": "success", "file_id": doc["file_id"]}

    monkeypatch.setattr(scheduling, "download_pdf_bytes", download)
    monkeypatch.setattr(scheduling, "extract_and_write", extract)
    with ThreadPoolExecutor(3) as downloads, ThreadPoolExecutor(2) as extracts:
        output = list(results([{"file_id": "bad"}, {"file_id": "good"}], downloads, extracts))
    failed = next(item for item in output if item["status"] == "failed")
    assert (failed["stage"], failed["doc"]["file_id"]) == (stage, "bad")
    assert {"status": "success", "file_id": "good"} in output
