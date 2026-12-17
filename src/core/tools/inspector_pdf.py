"""Resolve remote source PDFs by the canonical document identity, never filename."""
from hashlib import sha256
from pathlib import Path
from threading import RLock

from core.drive.auth_service import load_creds
from core.errors import ConfigurationError
from core.drive.drive_client import get_drive_service
from core.drive.index_downloads import download_pdf_bytes_for_index_item
from core.drive.archive_cache import ArchiveCache
from core.drive.fs_utils import atomic_output
from core.pipeline.fingerprints import file_digest, fingerprint


class SourcePDFError(Exception):
    def __init__(self, code, status=502):
        self.code, self.status = code, status
        super().__init__(code)


def remote_pdf_id(source):
    file_id = source.get("file_id")
    if source.get("local") or source.get("source_kind") == "local_pdf":
        return None
    if isinstance(file_id, str) and file_id and not file_id.startswith("local::"):
        return file_id
    if source.get("source_kind") != "zip_member":
        return source.get("google_drive_file_id")
    return None


class RemotePDFCache:
    def __init__(self, root: Path):
        self.root = root
        self.lock = RLock()
        self.creds = None
        self.archives = ArchiveCache()

    def get(self, payload):
        source = payload.get("source", {})
        file_id = remote_pdf_id(source)
        if not file_id:
            raise SourcePDFError("source_pdf_unavailable", 404)
        expected = payload.get("extraction", {}).get("source_sha256")
        identity = fingerprint([file_id, source.get("archive_file_id"),
                                source.get("archive_member_path"), expected])
        destination = self.root / (identity + ".pdf")
        with self.lock:
            # Legacy documents have no content hash: do not reuse cached bytes.
            if expected and destination.is_file() and file_digest(destination) == expected:
                return destination
            try:
                if self.creds is None:
                    self.creds = load_creds()
                drive = get_drive_service(self.creds)
                result = download_pdf_bytes_for_index_item(
                    drive, file_id=file_id,
                    source_kind=source.get("source_kind"),
                    archive_file_id=source.get("archive_file_id"),
                    archive_member_path=source.get("archive_member_path"),
                    archive_cache=self.archives if expected else None,
                )
            except ConfigurationError:
                raise SourcePDFError("drive_configuration_missing") from None
            except Exception:
                raise SourcePDFError("drive_access_failed") from None
            if result.get("status") != "success":
                raise SourcePDFError("drive_download_failed")
            data = result["data"]
            if not isinstance(data, bytes) or b"%PDF-" not in data[:1024]:
                raise SourcePDFError("source_not_pdf")
            if expected and sha256(data).hexdigest() != expected:
                raise SourcePDFError("source_pdf_hash_mismatch", 409)
            with atomic_output(destination, "wb") as stream:
                stream.write(data)
            return destination
