from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from types import SimpleNamespace
from pathlib import Path
import threading
from zipfile import ZipFile

from core.documents import acquisition
from core.drive.archive_utils import build_archive_member_id


def test_zip_members_share_disk_download_and_revalidate_remote_revision(tmp_path, monkeypatch):
    data = BytesIO()
    with ZipFile(data, "w") as zipped:
        zipped.writestr("a.pdf", b"PDF A")
        zipped.writestr("b.pdf", b"PDF B")
    state = {"version": "1", "downloads": 0, "metadata": 0}

    def metadata(**_):
        state["metadata"] += 1
        return {"id": "archive", "version": state["version"]}

    drive = SimpleNamespace(files=lambda: SimpleNamespace(
        get=lambda **_: SimpleNamespace(execute=metadata)))

    def download(_drive, _file_id, stream, **_):
        state["downloads"] += 1
        stream.write(data.getvalue())

    monkeypatch.setattr(acquisition, "get_drive_service", lambda _: drive)
    monkeypatch.setattr(acquisition, "download_into", download)
    docs = [{"file_id": build_archive_member_id("archive", f"{name}.pdf")}
            for name in ("a", "b")]
    cache = acquisition.DiskAcquisition(tmp_path / "sources", None, threading.Event())
    with ThreadPoolExecutor(2) as pool:
        first = list(pool.map(cache.acquire, docs))
    assert [Path(item["path"]).read_bytes() for item in first] == [b"PDF A", b"PDF B"]
    assert (state["downloads"], state["metadata"]) == (1, 2)
    cache.clean_remote()
    fresh = acquisition.DiskAcquisition(tmp_path / "sources", None, threading.Event())
    second = fresh.acquire(docs[0])
    assert second["sha256"] == first[0]["sha256"]
    assert state["downloads"] == 1  # Valid snapshot reused after revision check.
    state["version"] = "2"
    changed = acquisition.DiskAcquisition(tmp_path / "sources", None, threading.Event())
    changed.acquire(docs[0])
    assert state["downloads"] == 2
