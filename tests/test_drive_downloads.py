from types import SimpleNamespace

import pytest

from core.drive.downloads import download_file_bytes


def test_transient_chunk_error_is_retried_without_losing_downloaded_bytes(monkeypatch):
    http = pytest.importorskip("googleapiclient.http")
    httplib2 = pytest.importorskip("httplib2")
    attempts = []

    def request(_uri, _method, headers):
        attempts.append(headers["range"])
        if len(attempts) == 1:
            return httplib2.Response({"status": "503"}), b"unavailable"
        return httplib2.Response({"status": "206", "content-range": "bytes 0-2/3"}), b"PDF"

    media = SimpleNamespace(uri="https://example.invalid/pdf", headers={},
                            http=SimpleNamespace(request=request))
    drive = SimpleNamespace(files=lambda: SimpleNamespace(get_media=lambda **_: media))
    monkeypatch.setattr(http.time, "sleep", lambda _: None)
    assert download_file_bytes(drive, "file") == b"PDF"
    assert len(attempts) == 2
    assert attempts[0] == attempts[1]
