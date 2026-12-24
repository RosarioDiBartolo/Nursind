"""Acquire verified immutable PDF sources; OCR never owns the source bytes."""
from contextlib import contextmanager
from pathlib import Path
import threading
from zipfile import ZipFile

from core.drive.archive_utils import normalize_zip_member_path
from core.drive.downloads import download_into
from core.drive.drive_client import get_drive_service
from core.drive.fs_utils import atomic_output
from core.drive.index_downloads import resolve_index_pdf_source
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_signals import waiting
from core.documents.versioning import compatible_document
from core.documents.pdf_sources import PDFSources, source_store
from core.documents.retained_sources import retained_digest


@contextmanager
def _remote_lock(lock):
    with waiting("lock sorgente"):
        lock.acquire()
    try:
        yield
    finally:
        lock.release()


class SourceChanged(RuntimeError):
    """The scanned revision cannot be published. Refresh Scan first."""


class _TransferStream:
    def __init__(self, stream, on_bytes):
        self.stream, self.on_bytes = stream, on_bytes

    def write(self, data):
        size = self.stream.write(data)
        self.on_bytes(size)
        return size

    def __getattr__(self, name):
        return getattr(self.stream, name)


class DiskAcquisition:
    def __init__(self, root, creds, stop_event, *, out=None, signature=None, force=False, sources=None,
                 retries=3, on_transfer=None, on_bytes=None):
        self.root = Path(root)
        self.sources = sources or (source_store(Path(out).parent if Path(out).name == "documents" else Path(out)) if out else PDFSources(root))
        self.retries, self.on_transfer, self.on_bytes = retries, on_transfer, on_bytes
        self.creds = creds
        self.stop_event = stop_event
        self.out, self.signature, self.force = out, signature, force
        self._lock = threading.Lock()
        self._locks = {}
        self._remote = {}
        self._revisions = {}

    def _revision(self, file_id):
        with self._lock:
            lock = self._locks.setdefault(file_id, threading.RLock())
        with _remote_lock(lock):
            if file_id not in self._revisions:
                with waiting("rete"):
                    self._revisions[file_id] = get_drive_service(self.creds).files().get(
                        fileId=file_id, supportsAllDrives=True,
                        fields="id,version,modifiedTime,md5Checksum,size",
                    ).execute(num_retries=self.retries)
            return self._revisions[file_id]

    def _remote_file(self, file_id):
        with self._lock:
            lock = self._locks.setdefault(file_id, threading.RLock())
        with _remote_lock(lock):
            if file_id in self._remote:
                return self._remote[file_id]
            drive = get_drive_service(self.creds)
            revision = self._revision(file_id)
            key = fingerprint([file_id, revision])
            destination = self.root / "remote" / key
            stamp = destination.with_suffix(".json")
            reusable = False
            if destination.is_file() and stamp.is_file():
                try:
                    reusable = load_json(str(stamp))["sha256"] == file_digest(destination)
                except (OSError, ValueError, KeyError):
                    pass
            if not reusable:
                with atomic_output(destination, "w+b") as handle:
                    try:
                        stream = _TransferStream(handle, self.on_bytes) if self.on_bytes else handle
                        with waiting("rete"):
                            download_into(drive, file_id, stream, stop_event=self.stop_event, retries=self.retries)
                    finally:
                        if self.on_transfer:
                            self.on_transfer(handle.tell())
                with waiting("rete"):
                    current = drive.files().get(fileId=file_id, supportsAllDrives=True,
                        fields="id,version,modifiedTime,md5Checksum,size").execute(num_retries=self.retries)
                if current != revision:
                    destination.unlink(missing_ok=True)
                    stamp.unlink(missing_ok=True)
                    raise SourceChanged("Remote source changed during acquisition; refresh Scan")
                write_json(str(stamp), {"sha256": file_digest(destination)})
            self._remote[file_id] = destination
            return destination

    def _snapshot(self, doc, *, expected=None):
        file_id = doc['file_id']
        kind, archive, member = resolve_index_pdf_source(file_id)
        local = doc.get('local') or file_id.startswith('local::')
        if expected and (path := self.sources.resolve(expected)):
            return expected, path, doc.get('source_revision')
        if local:
            digest, path = self.sources.publish_file(doc['drive_path'], expected=expected)
            return digest, path, None
        revision = fingerprint([self._revision(archive or file_id), member])
        if doc.get('source_revision') and doc['source_revision'] != revision:
            raise ValueError('inventory_source_revision_mismatch')
        stamp = self.sources.root / '.refs' / (fingerprint([file_id, revision]) + '.json')
        try:
            saved = load_json(str(stamp))['sha256']
            if (not expected or saved == expected) and (path := self.sources.resolve(saved)):
                return saved, path, revision
        except (OSError, ValueError, KeyError):
            pass
        # Adopt legacy per-document snapshots only if their revision and digest agree.
        previous = self.root / 'documents' / (fingerprint(file_id) + '.pdf')
        old_stamp = previous.with_suffix('.json')
        try:
            saved = load_json(str(old_stamp))
            if saved['revision'] == revision and file_digest(previous) == saved['sha256']:
                if expected and expected != saved['sha256']:
                    raise ValueError('source_pdf_hash_mismatch')
                digest, path = self.sources.publish_file(previous, expected=saved['sha256'])
                previous.unlink(missing_ok=True)
                old_stamp.unlink(missing_ok=True)
                write_json(str(stamp), {'sha256': digest})
                return digest, path, revision
        except (OSError, KeyError):
            pass
        source = self._remote_file(archive or file_id)
        if kind == 'zip_member':
            with ZipFile(source) as zipped, zipped.open(normalize_zip_member_path(member)) as stream:
                digest, path = self.sources.publish(stream, expected=expected)
        else:
            digest, path = self.sources.publish_file(source, expected=expected)
        write_json(str(stamp), {'sha256': digest})
        return digest, path, revision

    def collect(self, doc, *, expected=None):
        """Publish only source bytes, without inspecting or running extraction."""
        file_id = doc['file_id']
        local = doc.get('local') or file_id.startswith('local::')
        _, archive, _ = resolve_index_pdf_source(file_id)
        if digest := retained_digest(doc):
            if expected and expected != digest:
                raise ValueError('source_pdf_hash_mismatch')
            path = self.sources.resolve(digest)
            if path is None:
                raise ValueError('retained_pdf_missing')
            return digest, path, doc['source_revision'], True
        if expected and (path := self.sources.resolve(expected)):
            return expected, path, doc.get('source_revision') or expected, True
        if local:
            before = file_digest(doc['drive_path'])
            if expected and before != expected:
                raise ValueError('source_pdf_hash_mismatch')
            reused = bool(self.sources.resolve(before))
            try:
                digest, path, _ = self._snapshot(doc, expected=before)
            except ValueError as exc:
                if str(exc) == 'source_pdf_hash_mismatch':
                    raise SourceChanged() from exc
                raise
            if file_digest(doc['drive_path']) != digest:
                raise SourceChanged()
            return digest, path, doc.get('source_revision') or digest, reused
        digest, path, revision = self._snapshot(doc, expected=expected)
        return digest, path, revision, (archive or file_id) not in self._remote

    def release_remote(self, file_id):
        if temp := self._remote.pop(file_id, None):
            temp.unlink(missing_ok=True)
            temp.with_suffix('.json').unlink(missing_ok=True)

    def recover(self, doc, expected):
        """Restore only source bytes, never invoke OCR or parse. Strict hash binding."""
        if not expected:
            raise ValueError('unverified_historical_source')
        digest, path, _ = self._snapshot(doc, expected=expected)
        return {'path': str(path), 'sha256': digest}

    def acquire(self, doc, collected=None):
        if self.stop_event.is_set():
            raise InterruptedError('Acquisition cancelled')
        file_id = doc['file_id']
        local = doc.get('local') or file_id.startswith('local::')
        _, archive, member = resolve_index_pdf_source(file_id)
        if collected is None and (retained := retained_digest(doc)):
            path = self.sources.resolve(retained)
            if path is None:
                raise ValueError('retained_pdf_missing')
            collected = (retained, path, doc['source_revision'])
        if collected is not None:
            source_hash, destination, revision = collected
        else:
            revision = None if local else fingerprint([self._revision(archive or file_id), member])
            source_hash = None
        if doc.get('source_revision') and revision and doc['source_revision'] != revision:
            raise ValueError('inventory_source_revision_mismatch')
        if local and collected is None:
            try:
                source_hash = file_digest(doc['drive_path'])
            except OSError:
                source_hash = None
        if not self.force and not doc.get('_force') and not doc.get('_resume_refresh') and doc.get('existing_doc_json'):
            payload = compatible_document(self.out, doc['existing_doc_json'], doc,
                                          source_sha256=source_hash, source_revision=revision,
                                          indexed=doc.get('_indexed', False))
            if payload is not None:
                metadata = payload['extraction']
                expected = metadata.get('source_sha256')
                if expected and (collected is None or metadata.get('source_revision') == revision):
                    if collected is None:
                        self.recover({**doc, 'source_revision': revision}, expected)
                    result = {'status': 'success', **payload['source'],
                              **{key: metadata.get(key) for key in (
                                  'selected_mode', 'has_text_layer', 'normal_quality',
                                  'vertical_quality', 'tried_vertical', 'ocr_pages', 'page_errors')},
                              'doc_json': doc['existing_doc_json'], 'completeness': 'complete',
                              'reused_document': True}
                    result['ocr_pages'] = metadata.get('ocr_pages') or 0
                    result['page_errors'] = metadata.get('page_errors') or []
                    return {'artifact': str(Path(self.out) / doc['existing_doc_json']), 'canonical_result': result,
                            'reused_page_count': payload['document']['page_count']}
        if collected is None:
            source_hash, destination, revision = self._snapshot(doc, expected=source_hash)
        return {'path': str(destination), 'sha256': source_hash,
                'source_revision': revision, 'artifact': str(destination)}

    def release(self, doc):
        # Only transient legacy copies may be released, not the shared PDF.
        path = self.root / 'documents' / (fingerprint(doc['file_id']) + '.pdf')
        path.unlink(missing_ok=True)
        path.with_suffix('.json').unlink(missing_ok=True)

    def clean_remote(self):
        # Remove only remote snapshots used by this run after successful import.
        for file_id in list(self._remote):
            self.release_remote(file_id)
