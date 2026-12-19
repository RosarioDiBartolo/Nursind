"""Read exact, hash-bound benchmark PDFs without changing operational artifacts."""

from pathlib import Path
from zipfile import BadZipFile, ZipFile

from core.drive.archive_utils import build_archive_member_id, normalize_zip_member_path
from core.drive.downloads import download_into
from core.drive.drive_client import get_drive_service
from core.pipeline.fingerprints import file_digest, fingerprint


class PdfSourceError(OSError):
    """Safe, actionable source failure, without remote paths or document names."""
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class PdfSourceMissing(PdfSourceError, FileNotFoundError):
    """Preserve the inaccessible-source contract of the crop benchmark."""


class BenchmarkSources:
    def __init__(self, run, cache, *, offline=False):
        self.run = Path(run).resolve()
        self.cache = Path(cache)
        self.offline = offline
        self.drive = None
        self.auth_failed = False

    def acquire(self, case, scratch):
        expected = case['pdf_sha256']
        file_id = case['drive_file_id']
        member = case.get('archive_member_path')
        source_id = build_archive_member_id(file_id, member) if member else file_id
        lot = (self.run / case['lot']).resolve()
        if not lot.is_relative_to(self.run):
            raise ValueError('invalid lot path')
        local = [self.cache / f'{expected}.pdf',
                 Path('.nursind-server/runs/.pdf-cache') / f'{expected}.pdf',
                 lot / 'artifacts/documents/.tasks/sources/documents' / f'{fingerprint(source_id)}.pdf']
        mismatch = False
        for path in local:
            if path.is_file():
                if file_digest(path) == expected:
                    return path, 'local_verified'
                mismatch = True
        if self.offline:
            if mismatch:
                raise PdfSourceMissing('pdf_cache_hash_mismatch', 'Local PDF hash differs from extracted source; use --allow-download to try Drive')
            raise PdfSourceMissing('pdf_not_cached', 'Original PDF not available locally; use --allow-download to retrieve it from Drive')
        if self.auth_failed:
            raise PdfSourceMissing('drive_auth_failed', 'Google Drive authentication failed; check the configured credentials')
        if self.drive is None:
            from core.drive.auth_service import load_creds
            try:
                self.drive = get_drive_service(load_creds())
            except Exception as exc:
                self.auth_failed = True
                raise PdfSourceError('drive_auth_failed', 'Google Drive authentication failed; check the configured credentials') from exc
        destination = scratch / f'{expected}.pdf'
        raw = scratch / 'source.zip' if member else destination
        try:
            with raw.open('wb') as stream:
                download_into(self.drive, file_id, stream)
        except InterruptedError:
            raise
        except Exception as exc:
            raise PdfSourceError('drive_download_failed', f'Original PDF download failed ({type(exc).__name__})') from exc
        if member:
            import shutil
            try:
                with ZipFile(raw) as zf, zf.open(normalize_zip_member_path(member)) as source, destination.open('wb') as out:
                    shutil.copyfileobj(source, out)
            except (BadZipFile, KeyError) as exc:
                raise PdfSourceError('archive_member_missing', 'Original PDF could not be recovered from its Drive archive') from exc
        if file_digest(destination) != expected:
            raise ValueError('source_sha256_mismatch')
        return destination, 'downloaded_verified'
