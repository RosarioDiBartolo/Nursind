"""Bounded hand-off between document download threads and extraction processes."""

from concurrent.futures import Executor, Future
from collections.abc import Iterable, Iterator
import logging
import threading

from core.documents.options import ExtractDocumentsFromIndexOptions
from core.documents.progress import completed_with_progress
from core.documents.workers import download_pdf_bytes, extract_and_write
from core.drive.archive_cache import ArchiveCache

logger = logging.getLogger(__name__)


def document_results(
    docs: Iterable[dict],
    *,
    download_pool: Executor,
    extract_pool: Executor,
    download_futures: dict[Future, dict],
    extract_futures: dict[Future, dict],
    download_workers: int,
    max_in_flight: int,
    creds,
    stop_event: threading.Event,
    options: ExtractDocumentsFromIndexOptions,
) -> Iterator[dict]:
    """Keep at most D download results and F extraction tasks alive.

    The caller owns the future maps so interruption can cancel/drain them.
    Consume extraction completions even while other downloads are slow.
    """
    remaining = iter(docs)
    archive_cache = ArchiveCache()
    exhausted = False
    while True:
        while not exhausted and len(download_futures) < download_workers:
            doc = next(remaining, None)
            if doc is None:
                exhausted = True
                break
            future = download_pool.submit(
                download_pdf_bytes, creds, doc, stop_event, archive_cache
            )
            download_futures[future] = doc
            del future

        # Completed downloads stay in the bounded window until extraction has room.
        waiting = list(extract_futures)
        if len(extract_futures) < max_in_flight:
            waiting.extend(download_futures)
        if not waiting:
            return
        future = next(completed_with_progress(waiting, stage="documents"))
        del waiting
        downloading = future in download_futures
        pending = download_futures if downloading else extract_futures
        doc = pending.pop(future)
        try:
            result = future.result()
        except Exception as exc:
            result = {
                "status": "failed",
                "stage": "download" if downloading else "extract",
                "reason": f"{type(exc).__name__}: {exc}",
                "doc": doc,
            }
        del future  # A completed download future owns the entire PDF byte buffer.

        if downloading and result["status"] == "success":
            logger.info("Queued for extraction: %s", doc.get("file_name") or doc["file_id"])
            future = extract_pool.submit(
                extract_and_write,
                result["data"],
                doc,
                options.out,
                options.min_normal_score,
                options.min_score_delta,
                options.ocr,
            )
            extract_futures[future] = doc
            del future, result
        else:
            yield result
            del result
