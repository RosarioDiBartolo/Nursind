"""Bounded transfers, with retry decisions and checkpoint writes on the coordinator."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from queue import Queue

from core.documents.acquisition import DiskAcquisition, SourceChanged
from core.documents.collection.plan import STEP, History, confirm, pending
from core.documents.pdf_sources import source_store
from core.documents.retained_sources import retained_digest
from core.drive import auth_service
from core.drive.index_downloads import resolve_index_pdf_source
from core.pipeline.completion import completed_with_progress
from core.pipeline.task_signals import run_signalled, signal, waiting


def archive_counts(cp):
    with cp.transaction() as db:
        return Counter(resolve_index_pdf_source(row[0])[1] for row in db.execute(
            """SELECT unit FROM checkpoint_units INDEXED BY checkpoint_pending
               WHERE lot=? AND step=? AND state IN ('pending','interrupted','retry') AND unit LIKE 'zip::%'""",
            (cp.lot, STEP)))


def failure(exc):
    if isinstance(exc, SourceChanged) or str(exc) == 'inventory_source_revision_mismatch':
        return 'source_changed_refresh_scan', False
    if isinstance(exc, (TimeoutError, ConnectionError)) or getattr(getattr(exc, 'resp', None), 'status', None) in (
            408, 429, 500, 502, 503, 504):
        return 'transient_download', True
    if isinstance(exc, FileNotFoundError):
        return 'source_missing', False
    if str(exc) in ('source_pdf_hash_mismatch', 'source_not_valid_pdf', 'invalid_history', 'credentials_unavailable', 'retained_pdf_missing', 'invalid_retained_source'):
        return str(exc), False
    return 'acquisition_failed', False


class Transfers:
    def __init__(self, directory, paths):
        self.lock = Lock()
        self.history = History(paths)
        self.store = source_store(paths.pipeline_root)
        self.acq = DiskAcquisition(directory, None, Event(), sources=self.store,
                                   retries=0, on_transfer=lambda _: signal("download", None),
                                   on_bytes=lambda size: signal("bytes", size))
        self.authenticated = False
        self.auth_failed = False

    def fetch(self, doc, binding, historical, retry):
        if retry:
            signal("retry", None)
        key = doc['file_id']
        _, archive, member = resolve_index_pdf_source(key)
        retained = retained_digest(doc)
        expected = retained or self.history.expected(doc, binding, historical)
        if retained and not self.store.resolve(retained):
            raise ValueError('retained_pdf_missing')
        if not (doc.get('local') or key.startswith('local::') or (expected and self.store.resolve(expected))):
            with waiting("lock autenticazione"), self.lock:
                if not self.authenticated:
                    if self.auth_failed:
                        raise ValueError('credentials_unavailable')
                    try:
                        with waiting("rete"):
                            self.acq.creds = auth_service.load_creds()
                    except Exception as exc:
                        self.auth_failed = True
                        raise ValueError('credentials_unavailable') from exc
                    self.authenticated = True
        digest, pdf, revision, reused = self.acq.collect(doc, expected=expected)
        if self.store.resolve(digest) != pdf:
            raise ValueError('source_pdf_hash_mismatch')
        result = dict(file_id=key, source_revision=revision, source_sha256=digest, pdf=str(pdf),
                      archive_file_id=archive, archive_member_path=member, size=pdf.stat().st_size)
        return result, pdf, reused


def dispatch(cp, config, items, stats, workers, outstanding, monitor):
    if not outstanding:
        return
    events = Queue()
    monitor.events = events
    try:
        with TemporaryDirectory(prefix="collect-") as scratch, ThreadPoolExecutor(max_workers=workers) as pool:
            archives = archive_counts(cp)
            transfers = Transfers(Path(scratch), config.paths)
            futures = {}
            try:
                while claims := cp.claim(STEP, limit=workers):
                    batch = list(pending(cp, claims, items))
                    futures = {
                        pool.submit(run_signalled, events, claim.key.unit, claim.key.unit, "io",
                                    transfers.fetch, (doc, binding, old, claim.retry), {}): claim
                        for claim, doc, binding, old in batch
                    }
                    monitor.slots(io=len(futures))
                    for future in completed_with_progress(futures, stage="Collect PDF"):
                        claim = futures.pop(future)
                        monitor.slots(io=len(futures))
                        try:
                            result, pdf, reused = future.result()
                        except Exception as exc:
                            code, transient = failure(exc)
                            if cp.fail(claim, code, retryable=transient):
                                monitor.retry_pending(claim.key.unit)
                                continue
                            outcome = "failed"
                        else:
                            confirm(cp, claim, dict(result, lot=cp.lot), pdf)
                            outcome = "reused" if reused else "new"
                            stats[outcome] += 1
                        key = claim.key.unit
                        monitor.document(key, outcome, available=int(outcome != "failed"))
                        _, archive, _ = resolve_index_pdf_source(key)
                        if archive:
                            archives[archive] -= 1
                        if not archive or not archives[archive]:
                            transfers.acq.release_remote(archive or key)
            except KeyboardInterrupt:
                monitor.phase_changed("annullamento", wait="worker")
                transfers.acq.stop_event.set()
                for future in futures:
                    future.cancel()
                raise
    finally:
        with monitor.lock:
            monitor.drain()
            monitor.events = None
            monitor.slots(io=0)
            stats.update(downloads=monitor.downloads, bytes_transferred=monitor.transferred,
                         retries=monitor.retries)
