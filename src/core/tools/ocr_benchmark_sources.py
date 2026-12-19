"""Read exact, hash-bound benchmark PDFs without changing operational artifacts."""

from pathlib import Path
from zipfile import ZipFile

from core.drive.archive_utils import build_archive_member_id, normalize_zip_member_path
from core.drive.downloads import download_into
from core.drive.drive_client import get_drive_service
from core.pipeline.fingerprints import file_digest, fingerprint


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
        for path in local:
            if path.is_file() and file_digest(path) == expected:
                return path, 'local_verified'
        if self.offline or self.auth_failed:
            raise FileNotFoundError('verified PDF not available locally')
        if self.drive is None:
            from core.drive.auth_service import load_creds
            try:
                self.drive = get_drive_service(load_creds())
            except Exception:
                self.auth_failed = True
                raise
        destination = scratch / f'{expected}.pdf'
        raw = scratch / 'source.zip' if member else destination
        with raw.open('wb') as stream:
            download_into(self.drive, file_id, stream)
        if member:
            import shutil
            with ZipFile(raw) as zf, zf.open(normalize_zip_member_path(member)) as source, destination.open('wb') as out:
                shutil.copyfileobj(source, out)
        if file_digest(destination) != expected:
            raise ValueError('source_sha256_mismatch')
        return destination, 'downloaded_verified'
