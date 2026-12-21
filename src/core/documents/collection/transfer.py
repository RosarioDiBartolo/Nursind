"""Bounded transfers, with retry decisions and checkpoint writes on the coordinator."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock

from core.documents.acquisition import DiskAcquisition, SourceChanged
from core.documents.collection.plan import STEP, History, confirm, pending
from core.documents.pdf_sources import source_store
from core.drive import auth_service
from core.drive.index_downloads import resolve_index_pdf_source
from core.pipeline.completion import completed_with_progress
from core.pipeline.progress import progress_operation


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
    if str(exc) in ('source_pdf_hash_mismatch', 'source_not_valid_pdf', 'invalid_history', 'credentials_unavailable'):
        return str(exc), False
    return 'acquisition_failed', False


class Transfers:
    def __init__(self, directory, paths, stats):
        self.stats = stats
        self.lock = Lock()
        self.history = History(paths)
        self.store = source_store(paths.pipeline_root)
        self.acq = DiskAcquisition(directory, None, Event(), sources=self.store,
                                   retries=0, on_transfer=self.transferred)
        self.authenticated = False
        self.auth_failed = False

    def transferred(self, size):
        with self.lock:
            self.stats['downloads'] += 1
            self.stats['bytes_transferred'] += size

    def fetch(self, doc, binding, historical):
        key = doc['file_id']
        _, archive, member = resolve_index_pdf_source(key)
        expected = self.history.expected(doc, binding, historical)
        if not (doc.get('local') or key.startswith('local::') or (expected and self.store.resolve(expected))):
            with self.lock:
                if not self.authenticated:
                    if self.auth_failed:
                        raise ValueError('credentials_unavailable')
                    try:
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


def dispatch(cp, config, items, stats, workers, outstanding):
    if not outstanding:
        return
    with progress_operation(f'Collect PDF | {cp.lot} | trasferimenti', total=outstanding) as progress, \
            TemporaryDirectory(prefix='collect-') as scratch, ThreadPoolExecutor(max_workers=workers) as pool:
        archives = archive_counts(cp)
        transfers = Transfers(Path(scratch), config.paths, stats)

        def activity(running):
            progress.set_activity(
                f"attesa download o verifica | in corso={running} | pendenti={outstanding-progress.done-running} "
                f"| disponibili={stats['new']+stats['reused']}/{stats['included']} | riusi={stats['reused']} "
                f"| errori={stats['failed']} | retry={stats['retries']} | byte={stats['bytes_transferred']}")

        try:
            while claims := cp.claim(STEP, limit=workers):
                activity(len(claims))
                batch = list(pending(cp, claims, items))
                futures = {pool.submit(transfers.fetch, doc, binding, old): claim
                           for claim, doc, binding, old in batch}
                running = len(futures)
                for future in completed_with_progress(futures, stage='Collect PDF'):
                    claim = futures[future]
                    running -= 1
                    try:
                        result, pdf, reused = future.result()
                    except Exception as exc:
                        code, transient = failure(exc)
                        if cp.fail(claim, code, retryable=transient):
                            stats['retries'] += 1
                            activity(running)
                            continue
                        stats['failed'] += 1
                    else:
                        confirm(cp, claim, dict(result, lot=cp.lot), pdf)
                        stats['reused' if reused else 'new'] += 1
                    key = claim.key.unit
                    _, archive, _ = resolve_index_pdf_source(key)
                    if archive:
                        archives[archive] -= 1
                    if not archive or not archives[archive]:
                        transfers.acq.release_remote(archive or key)
                    progress.advance()
                    activity(running)
        except KeyboardInterrupt:
            transfers.acq.stop_event.set()
            raise
        progress.finish(status='partial' if stats['failed'] else None, details=progress.message())
