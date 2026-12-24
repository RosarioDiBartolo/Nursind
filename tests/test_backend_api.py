from fastapi.testclient import TestClient
from conftest import detached_fixture_catalog
import pytest

from api.security import SecuritySettings
from api.server import create_app


def test_local_api_contract(tmp_path):
    with TestClient(create_app(tmp_path, tmp_path / "state", SecuritySettings()), base_url="http://localhost") as client:
        assert client.get("/api/health").json() == {"status": "ok", "api_version": 1}
        assert client.get("/api/lots").json() == []
        assert client.get("/api/explorer?lot=missing").status_code == 404
        assert client.get("/api/lots", headers={"Host": "public.example.org"}).status_code == 400
        assert client.post("/api/merge", json={"lot": "missing"}).status_code == 400
        assert client.post("/api/merge", json={}, headers={"Origin": "https://evil.example.org"}).status_code == 403
        assert client.post("/api/merge", content="bad").status_code == 415
        assert "no-store" in client.get("/api/lots").headers["cache-control"]


def test_remote_access_and_cors(tmp_path):
    origin = "https://explorer.example.org"
    security = SecuritySettings((origin,), "https://test.cloudflareaccess.com", "aud")
    with TestClient(create_app(tmp_path, tmp_path / "state", security,
                               verifier=lambda token: token == "valid")) as client:
        assert client.get("/api/lots").status_code == 401
        assert client.get("/api/pdf", headers={"cf-access-jwt-assertion": "forged"}).status_code == 401
        assert client.post("/api/merge", json={}).status_code == 401
        preflight = client.options("/api/manual-gap-review", headers={
            "Origin": origin, "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type"})
        assert preflight.status_code == 200
        assert preflight.headers["access-control-allow-origin"] == origin
        response = client.get("/api/lots", headers={"Origin": origin, "cf-access-jwt-assertion": "valid"})
        assert response.status_code == 200
        assert response.headers["access-control-allow-credentials"] == "true"
        assert client.get("/api/lots", headers={"Origin": "https://evil.example.org",
                                               "cf-access-jwt-assertion": "valid"}).status_code == 403


def test_remote_requires_auth():
    with pytest.raises(ValueError):
        SecuritySettings(("https://explorer.example.org",))
    with pytest.raises(ValueError):
        SecuritySettings().validate_bind("0.0.0.0")
    with pytest.raises(ValueError):
        SecuritySettings(issuer="https://evil.example.org", audience="aud")


def test_review_and_merge_use_canonical_pipeline(tmp_path):
    from test_semantic_pipeline import publish
    from core.semantic.parsing import publish_parsed
    from core.semantic.merge import merge_integrations
    from core.semantic.publication import read_documents
    from core.semantic.manual_gap_review import load_reviews

    root = tmp_path / "lot"
    publish(root)
    publish_parsed(root)
    info = merge_integrations(root)
    doc = next(read_documents(root, "effective"))
    page = doc["pages"][0]
    with TestClient(create_app(tmp_path, tmp_path / "state", SecuritySettings(),catalog=detached_fixture_catalog(tmp_path)),
                    base_url="http://localhost") as client:
        payload = {"lot": "lot", "document_id": doc["document_id"],
                   "page_ref": page["page_ref"], "generation": info["generation"], "checked": True}
        response = client.post("/api/manual-gap-review", json=payload)
        assert response.status_code == 201
        assert response.json()["manual_reviewed"] is True
        assert page["page_ref"] in load_reviews(root)
        assert client.post("/api/manual-gap-review", json=dict(payload, generation="0"*64)).status_code == 409
        published = client.post("/api/merge", json={"lot": "lot"})
        assert published.status_code == 201
        assert published.json()["published"] is True
        effective = next(read_documents(root, "effective"))
        assert effective["document_id"] == doc["document_id"]


def test_access_signature_issuer_audience_and_expiry(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    import jwt
    from cryptography.hazmat.primitives.asymmetric import rsa
    from api.security import AccessVerifier

    security = SecuritySettings(("https://explorer.example.org",), "https://team.cloudflareaccess.com", "aud")
    verifier = AccessVerifier(security)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setattr(verifier.keys, "get_signing_key_from_jwt",
                        lambda token: SimpleNamespace(key=key.public_key()))
    claims = {"iss": security.issuer, "aud": [security.audience], "sub": "reviewer",
              "exp": datetime.now(timezone.utc) + timedelta(minutes=5)}
    sign = lambda values: jwt.encode(values, key, algorithm="RS256")
    assert verifier(sign(claims))
    assert not verifier(sign(dict(claims, aud=["wrong"])))
    assert not verifier(sign(dict(claims, iss="https://other.cloudflareaccess.com")))
    assert not verifier(sign(dict(claims, exp=datetime.now(timezone.utc) - timedelta(minutes=1))))
    assert not verifier(jwt.encode(claims, "fake", algorithm="HS256"))
    assert not verifier("")


def test_pdf_bytes_and_range_are_private(tmp_path):
    import json
    from hashlib import sha256

    folder = tmp_path / "lot" / "documents" / "docs"
    folder.mkdir(parents=True)
    import fitz
    pdf=tmp_path/"source.pdf"
    with fitz.open() as document:
        document.new_page();document.save(pdf)
    data=pdf.read_bytes()
    payload = {"source": {"local": True, "drive_path": str(pdf)},
               "document": {"page_count": 1},
               "extraction": {"source_sha256": sha256(data).hexdigest()}}
    (folder / "card.json").write_text(json.dumps(payload), encoding="utf-8")
    origin = "https://explorer.example.org"
    security = SecuritySettings((origin,), "https://team.cloudflareaccess.com", "aud")
    with TestClient(create_app(tmp_path, tmp_path / "state", security,catalog=detached_fixture_catalog(tmp_path),
                               verifier=lambda token: token == "valid")) as client:
        params = {"lot": "lot", "doc": "card.json"}
        assert client.get("/api/pdf", params=params).status_code == 401
        headers = {"Origin": origin, "cf-access-jwt-assertion": "valid"}
        result = client.get("/api/pdf", params=params, headers=headers)
        assert result.status_code == 200 and result.content == data
        assert result.headers["content-type"] == "application/pdf"
        assert "no-store" in result.headers["cache-control"]
        result = client.get("/api/pdf", params=params, headers=dict(headers, Range="bytes=0-7"))
        assert result.status_code == 206 and result.content == data[:8]
        assert "Content-Range" in result.headers["access-control-expose-headers"]
        (tmp_path/"sources"/(sha256(data).hexdigest()+".pdf")).write_bytes(b"changed")
        pdf.write_bytes(b"%PDF-1.4\nchanged")
        assert client.get("/api/pdf", params=params, headers=headers).status_code == 409


def test_workspace_pdf_remains_available_during_pending_parse(tmp_path, caplog, monkeypatch):
    import json
    from hashlib import sha256
    from time import sleep
    from api import inspector
    from core.pipeline.progress import progress_operation
    from core.semantic.parsing import publish_parsed
    from core.semantic.source import pending_path
    from core.workspace.store import Workspace
    from test_semantic_pipeline import publish

    root = tmp_path / 'lot'
    publish(root)
    source = tmp_path / 'source.pdf'
    import fitz
    with fitz.open() as document:
        document.new_page();document.save(source)
    data=source.read_bytes()
    card = root / 'documents/docs/card.json'
    payload = json.loads(card.read_text())
    payload['source'] = {'local': True, 'drive_path': str(source)}
    payload['extraction']['source_sha256'] = sha256(data).hexdigest()
    card.write_text(json.dumps(payload))
    publish_parsed(root)
    workspace = Workspace(tmp_path / '.workspace.sqlite')
    workspace.initialize()
    workspace.import_lot('lot', root)
    pending_path(root).write_text('{"phase":"running"}')
    caplog.set_level('INFO')
    monkeypatch.setattr(inspector, 'progress_operation', lambda *args, **kwargs:
                        progress_operation(*args, interval=.01, **kwargs))
    from core.documents import pdf_sources
    from core.tools.inspector_pdf import SourcePDFError
    digest = pdf_sources.file_digest
    def slow_digest(path):
        sleep(.05)
        return digest(path)
    monkeypatch.setattr(pdf_sources, 'file_digest', slow_digest)
    service = inspector.InspectorService(inspector.Catalog(tmp_path), tmp_path / 'state')
    params = {'lot': 'lot', 'doc': 'card.json'}
    assert service.get('/api/pdf', params).pdf.read_bytes() == data
    assert 'PDF disponibile | impronta=verificata' in caplog.text
    assert 'nessun elemento completato' in caplog.text
    with pytest.raises(inspector.ArtifactUnavailable):
        service.get('/api/pdf', dict(params, doc='../card.json'))
    (card.parent / 'unregistered.json').write_text(json.dumps(payload))
    with pytest.raises(inspector.ArtifactUnavailable):
        service.get('/api/pdf', dict(params, doc='unregistered.json'))
    changed_payload = dict(payload, extraction={'source_sha256': '0' * 64})
    card.write_text(json.dumps(changed_payload))
    with pytest.raises(SourcePDFError, match='source_pdf_hash_mismatch'):
        service.get('/api/pdf', params)
    card.write_text(json.dumps(payload))
    (tmp_path/'sources'/(sha256(data).hexdigest()+'.pdf')).write_bytes(b'changed')
    source.write_bytes(b'%PDF-1.4\nchanged')
    with pytest.raises(SourcePDFError, match='source_pdf_hash_mismatch'):
        service.get('/api/pdf', params)
    assert pending_path(root).is_file()


def test_proxy_mode_authentication(tmp_path, monkeypatch):
    import secrets
    token = secrets.token_hex(32)
    origin = "https://explorer.example.org"
    monkeypatch.setenv("NURSIND_AUTH_MODE", "proxy")
    monkeypatch.setenv("NURSIND_ALLOWED_ORIGINS", origin)
    monkeypatch.delenv("NURSIND_BACKEND_TOKEN", raising=False)
    with pytest.raises(ValueError):
        SecuritySettings.from_env()
    monkeypatch.setenv("NURSIND_BACKEND_TOKEN", "invalid")
    with pytest.raises(ValueError):
        SecuritySettings.from_env()
    monkeypatch.setenv("NURSIND_BACKEND_TOKEN", token)
    settings = SecuritySettings.from_env()
    assert settings.remote
    assert token not in repr(settings)
    with TestClient(create_app(tmp_path, tmp_path / "state", settings)) as client:
        for path in ("/api/health", "/api/lots", "/api/pdf", "/api/workspace/status"):
            assert client.get(path).status_code == 401
        assert client.get("/api/health", headers={"cf-access-jwt-assertion": token}).status_code == 401
        assert client.get("/api/health", headers={"x-nursind-backend-token": secrets.token_hex(32)}).status_code == 401
        headers = {"x-nursind-backend-token": token}
        assert client.get("/api/health", headers=headers).status_code == 200
        assert client.post("/api/merge", json={}).status_code == 401
        assert client.get("/api/lots", headers=dict(headers, Origin="https://evil.example.org")).status_code == 403


def test_public_demo_isolated_from_operational_catalog(tmp_path, monkeypatch):
    import secrets
    from test_semantic_pipeline import publish
    operational = tmp_path / "operations"
    publish(operational / "PRIVATE", employee="Not public")
    private_state = tmp_path / "private-state"
    token = secrets.token_hex(32)
    monkeypatch.setenv("NURSIND_DEMO_TOKEN", token)
    monkeypatch.setenv("NURSIND_BACKEND_TOKEN", secrets.token_hex(32))
    monkeypatch.setenv("NURSIND_ALLOWED_ORIGINS", "https://explorer.example.org")
    settings = SecuritySettings.from_env("demo")
    headers = {"x-nursind-demo-token": token}
    with TestClient(create_app(operational, private_state, settings)) as client:
        assert client.get("/api/health").status_code == 401
        assert client.get("/api/health", headers={"x-nursind-backend-token": token}).status_code == 401
        response = client.get("/api/health", headers=headers)
        assert response.json()["mode"] == "demo"
        assert response.headers["X-Nursind-Mode"] == "demo"
        assert client.get("/api/lots", headers=headers).json() == ["DEMO/SINTETICO"]
        assert client.get("/api/documents?lot=PRIVATE", headers=headers).status_code == 404
        assert client.get("/api/explorer?lot=DEMO/SINTETICO&stage=effective", headers=headers).status_code == 200
        pdf = client.get("/api/pdf", params={"lot": "DEMO/SINTETICO", "doc": "demo.json"}, headers=headers)
        assert pdf.status_code == 200 and pdf.content.startswith(b"%PDF")
        assert client.post("/api/merge", json={"lot": "DEMO/SINTETICO"}, headers=headers).status_code == 405
        assert client.post("/api/annotations", json={}, headers=headers).status_code == 405
    assert not private_state.exists()
    assert SecuritySettings.from_env("local").remote is False


def test_demo_mode_requires_separate_secret(monkeypatch):
    monkeypatch.delenv("NURSIND_DEMO_TOKEN", raising=False)
    with pytest.raises(ValueError):
        SecuritySettings.from_env("demo")
    monkeypatch.setenv("NURSIND_DEMO_TOKEN", "a" * 64)
    monkeypatch.setenv("NURSIND_BACKEND_TOKEN", "a" * 64)
    with pytest.raises(ValueError):
        SecuritySettings.from_env("demo")


def test_second_local_vite_port_can_submit_without_allowing_remote_origins(tmp_path):
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        route='/api/workspace/event'
        for origin in ('http://127.0.0.1:5174','http://localhost:5174'):
            # Missing lot is rejected by the mutation handler, not by origin security.
            result=client.post(route,json={},headers={'Origin':origin})
            assert result.status_code==409
        assert client.post(route,json={},headers={'Origin':'https://evil.example'}).status_code==403
