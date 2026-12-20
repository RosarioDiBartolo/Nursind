from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from types import SimpleNamespace
from pathlib import Path
import threading
from zipfile import ZipFile

from core.documents import acquisition
from core.drive.archive_utils import build_archive_member_id
from tests.test_document_tasks import make_pdf


def test_zip_members_share_disk_download_and_revalidate_remote_revision(tmp_path, monkeypatch):
    data = BytesIO()
    a,b=make_pdf(1,rows=1,title="A"),make_pdf(1,rows=1,title="B")
    with ZipFile(data, "w") as zipped:
        zipped.writestr("a.pdf", a)
        zipped.writestr("b.pdf", b)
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
    assert [Path(item["path"]).read_bytes() for item in first] == [a, b]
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


def test_adopt_legacy_remote_snapshot_without_download(tmp_path, monkeypatch):
    from core.documents.pdf_sources import PDFSources
    from core.pipeline.fingerprints import file_digest, fingerprint
    from core.drive.io_json import write_json
    pdf=make_pdf(1,rows=2)
    root=tmp_path/'legacy'
    store=PDFSources(tmp_path/'sources')
    revision={'id':'remote','version':'1'}
    old=root/'remote'/fingerprint(['remote',revision])
    old.parent.mkdir(parents=True)
    old.write_bytes(pdf)
    write_json(str(old.with_suffix('.json')),{'sha256':file_digest(old)})
    monkeypatch.setattr(acquisition,'get_drive_service',lambda _:object())
    monkeypatch.setattr(acquisition,'download_into',lambda *a,**k: __import__('pytest').fail('unexpected download'))
    acq=acquisition.DiskAcquisition(root,None,threading.Event(),sources=store)
    monkeypatch.setattr(acq,'_revision',lambda _:revision)
    result=acq.acquire({'file_id':'remote'})
    assert Path(result['path']).read_bytes()==pdf
    acq.clean_remote()
    assert not old.exists()
    next_lot=acquisition.DiskAcquisition(tmp_path/'other',None,threading.Event(),sources=store)
    monkeypatch.setattr(next_lot,'_revision',lambda _:revision)
    assert next_lot.acquire({'file_id':'remote'})['path']==result['path']
