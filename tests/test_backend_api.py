from fastapi.testclient import TestClient
import pytest

from api.security import SecuritySettings
from api.server import create_app


def test_local_api_contract(tmp_path):
    with TestClient(create_app(tmp_path, tmp_path / "state", SecuritySettings())) as client:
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
