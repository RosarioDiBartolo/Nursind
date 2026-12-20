from hashlib import sha256
import pytest
from core.tools import inspector_pdf
from tests.test_document_tasks import make_pdf

def test_remote_pdf_cache_verified(tmp_path, monkeypatch):
    data = make_pdf(1,rows=1)
    calls = []
    monkeypatch.setattr(inspector_pdf, "load_creds", lambda: object())
    monkeypatch.setattr(inspector_pdf, "get_drive_service", lambda creds: object())
    def download(drive, **kwargs):
        calls.append(kwargs["file_id"])
        return {"status": "success", "data": data}
    monkeypatch.setattr(inspector_pdf, "download_pdf_bytes_for_index_item", download)
    cache = inspector_pdf.RemotePDFCache(tmp_path)
    payload = {"source": {"file_id": "drive-id"}, "extraction": {"source_sha256": sha256(data).hexdigest()}}
    assert cache.get(payload).read_bytes() == data
    assert cache.get(payload).read_bytes() == data
    assert calls == ["drive-id"]

def test_remote_pdf_rejects_mismatch(tmp_path, monkeypatch):
    monkeypatch.setattr(inspector_pdf, "load_creds", lambda: object())
    monkeypatch.setattr(inspector_pdf, "get_drive_service", lambda creds: object())
    monkeypatch.setattr(inspector_pdf, "download_pdf_bytes_for_index_item",
                        lambda *a, **k: {"status": "success", "data": b"%PDF-1.4\nchanged"})
    cache = inspector_pdf.RemotePDFCache(tmp_path)
    with pytest.raises(inspector_pdf.SourcePDFError, match="source_pdf_hash_mismatch"):
        cache.get({"source": {"file_id": "drive-id"}, "extraction": {"source_sha256": "0"*64}})
    assert not list(tmp_path.glob("*.pdf"))
