"""Acquire immutable PDF snapshots on disk without transferring PDF bytes to workers."""

from pathlib import Path
import shutil
import threading
from zipfile import ZipFile

from core.drive.archive_utils import normalize_zip_member_path
from core.drive.downloads import download_into
from core.drive.drive_client import get_drive_service
from core.drive.fs_utils import atomic_output
from core.drive.index_downloads import resolve_index_pdf_source
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.documents.versioning import compatible_document


class DiskAcquisition:
    def __init__(self, root, creds, stop_event, *, out=None, signature=None, force=False):
        self.root = Path(root)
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
        with lock:
            if file_id not in self._revisions:
                self._revisions[file_id] = get_drive_service(self.creds).files().get(
                    fileId=file_id, supportsAllDrives=True,
                    fields="id,version,modifiedTime,md5Checksum,size",
                ).execute(num_retries=3)
            return self._revisions[file_id]

    def _remote_file(self, file_id):
        with self._lock:
            lock = self._locks.setdefault(file_id, threading.RLock())
        with lock:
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
                    download_into(drive, file_id, handle, stop_event=self.stop_event)
                digest = file_digest(destination)
                current = drive.files().get(fileId=file_id, supportsAllDrives=True,
                    fields="id,version,modifiedTime,md5Checksum,size").execute(num_retries=3)
                if current != revision:
                    destination.unlink(missing_ok=True)
                    stamp.unlink(missing_ok=True)
                    raise RuntimeError("Remote source changed during acquisition; retry the document")
                write_json(str(stamp), {"sha256": digest})
            self._remote[file_id] = destination
            return destination

    def acquire(self, doc):
        if self.stop_event.is_set():
            raise InterruptedError("Acquisition cancelled")
        file_id = doc["file_id"]
        destination = self.root / "documents" / (fingerprint(file_id) + ".pdf")
        kind, archive, member = resolve_index_pdf_source(file_id)
        local = doc.get("local") or file_id.startswith("local::")
        revision = None if local else fingerprint([self._revision(archive or file_id), member])
        snapshot_revision = file_digest(doc["drive_path"]) if local else revision
        if not self.force and not doc.get("_force") and not doc.get("_resume_refresh") and doc.get("existing_doc_json"):
            artifact = Path(self.out) / doc["existing_doc_json"]
            try:
                payload = compatible_document(self.out, doc["existing_doc_json"], doc,
                                              source_sha256=snapshot_revision if local else None,
                                              source_revision=revision, indexed=doc.get("_indexed", False))
                if payload is not None:
                    metadata = payload["extraction"]
                    result = {"status": "success", **payload["source"],
                              **{key: metadata.get(key) for key in (
                                  "selected_mode", "has_text_layer", "normal_quality",
                                  "vertical_quality", "tried_vertical", "ocr_pages", "page_errors")},
                              "doc_json": doc["existing_doc_json"], "completeness": "complete",
                              "reused_document": True}
                    result["ocr_pages"] = metadata.get("ocr_pages") or 0
                    result["page_errors"] = metadata.get("page_errors") or []
                    return {"artifact": str(artifact), "canonical_result": result}
            except (OSError, ValueError, KeyError, TypeError):
                pass
        stamp = destination.with_suffix(".json")
        if destination.is_file() and stamp.is_file():
            try:
                saved = load_json(str(stamp))
                if (saved["revision"] == snapshot_revision
                        and saved["sha256"] == file_digest(destination)):
                    return {"path": str(destination), "artifact": str(destination),
                            "sha256": saved["sha256"], "source_revision": revision}
            except (OSError, ValueError, KeyError):
                pass
        if doc.get("local") or file_id.startswith("local::"):
            source = Path(doc["drive_path"])
            with source.open("rb") as stream, atomic_output(destination, "wb") as handle:
                shutil.copyfileobj(stream, handle, length=1024 * 1024)
        elif kind == "zip_member":
            source = self._remote_file(archive)
            with ZipFile(source) as zipped, zipped.open(normalize_zip_member_path(member)) as stream:
                with atomic_output(destination, "wb") as handle:
                    shutil.copyfileobj(stream, handle, length=1024 * 1024)
        else:
            source = self._remote_file(file_id)
            with source.open("rb") as stream, atomic_output(destination, "wb") as handle:
                shutil.copyfileobj(stream, handle, length=1024 * 1024)
        digest = file_digest(destination)
        if local and digest != snapshot_revision:
            raise RuntimeError("Source changed while acquiring the PDF; retry the document")
        write_json(str(stamp), {"revision": snapshot_revision, "sha256": digest})
        return {"path": str(destination), "sha256": digest,
                "source_revision": revision,
                "artifact": str(destination)}

    def release(self, doc):
        path = self.root / "documents" / (fingerprint(doc["file_id"]) + ".pdf")
        path.unlink(missing_ok=True)
        path.with_suffix(".json").unlink(missing_ok=True)

    def clean_remote(self):
        # Only this run's downloaded archives/files; page checkpoints stay persistent.
        directory = self.root / "remote"
        if directory.is_dir():
            for path in directory.iterdir():
                if path.is_file():
                    path.unlink()
