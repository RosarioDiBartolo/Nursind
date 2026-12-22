"""Resolve originals by content identity, restoring to the shared source store if needed."""
from pathlib import Path
from threading import RLock

from core.drive.auth_service import load_creds
from core.errors import ConfigurationError
from core.drive.drive_client import get_drive_service
from core.drive.index_downloads import download_pdf_bytes_for_index_item
from core.drive.archive_cache import ArchiveCache
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint


class SourcePDFError(Exception):
    def __init__(self, code, status=502):
        self.code, self.status = code, status
        super().__init__(code)


def remote_pdf_id(source):
    file_id = source.get('file_id')
    if source.get('local') or source.get('source_kind') == 'local_pdf':
        return None
    if isinstance(file_id,str) and file_id and not file_id.startswith('local::'):
        return file_id
    if source.get('source_kind') != 'zip_member':
        return source.get('google_drive_file_id')
    return None


class RemotePDFCache:
    """Compatibility name: root is the shared source store, not an Explorer cache."""
    def __init__(self, root: Path, *, legacy_root=None):
        self.sources = PDFSources(root)
        self.legacy_root = Path(legacy_root) if legacy_root is not None else None
        self.lock = RLock()
        self.creds = None
        self.archives = ArchiveCache()

    def get(self, payload):
        source = payload.get('source', {})
        expected = payload.get('extraction', {}).get('source_sha256')
        if not expected:
            raise SourcePDFError('source_hash_unavailable',409)
        with self.lock:
            if path := self.sources.resolve(expected):
                return path
            try:
                if self.legacy_root is not None:
                    identity=fingerprint([remote_pdf_id(source),source.get('archive_file_id'),source.get('archive_member_path'),expected])
                    previous=self.legacy_root/(identity+'.pdf')
                    if previous.is_file():
                        try:
                            _,path=self.sources.publish_file(previous,expected=expected)
                            previous.unlink(missing_ok=True)
                            return path
                        except (OSError,ValueError,RuntimeError):
                            pass
                if source.get('local') or source.get('source_kind') == 'local_pdf':
                    _,path=self.sources.publish_file(source.get('drive_path') or '',expected=expected)
                    return path
                file_id=remote_pdf_id(source)
                if not file_id:
                    raise SourcePDFError('source_pdf_unavailable',404)
                if self.creds is None:
                    self.creds=load_creds()
                drive=get_drive_service(self.creds)
                result=download_pdf_bytes_for_index_item(drive,file_id=file_id,
                    source_kind=source.get('source_kind'),archive_file_id=source.get('archive_file_id'),
                    archive_member_path=source.get('archive_member_path'),archive_cache=self.archives)
                if result.get('status')!='success':
                    raise SourcePDFError('drive_download_failed')
                _,path=self.sources.publish_bytes(result['data'],expected=expected)
                return path
            except ConfigurationError:
                raise SourcePDFError('drive_configuration_missing',503) from None
            except SourcePDFError:
                raise
            except ValueError as exc:
                raise SourcePDFError('source_pdf_hash_mismatch' if str(exc)=='source_pdf_hash_mismatch' else 'source_not_pdf',409) from None
            except Exception:
                raise SourcePDFError('source_pdf_unavailable',404) from None
