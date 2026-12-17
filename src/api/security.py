"""Fail-closed configuration and Cloudflare Access JWT validation."""
from dataclasses import dataclass, field
import hmac
import re
import os
from urllib.parse import urlsplit

import jwt


LOCAL_ORIGINS = ("http://localhost:5173", "http://127.0.0.1:5173",
                 "http://localhost:5174", "http://127.0.0.1:5174",
                 "http://localhost:8765", "http://127.0.0.1:8765")


@dataclass(frozen=True)
class SecuritySettings:
    origins: tuple[str, ...] = LOCAL_ORIGINS
    issuer: str = ""
    audience: str = ""
    proxy_token: str = field(default="", repr=False)
    demo: bool = False

    def __post_init__(self):
        if self.demo and not self.proxy_token:
            raise ValueError("Demo requires a separate origin credential")
        if self.proxy_token:
            if not re.fullmatch(r"[a-f0-9]{64}", self.proxy_token):
                raise ValueError("Proxy authentication requires a random 256-bit hex secret")
            if self.issuer or self.audience:
                raise ValueError("Configure exactly one remote authentication method")
        if bool(self.issuer) != bool(self.audience):
            raise ValueError("Configure both NURSIND_ACCESS_ISSUER and NURSIND_ACCESS_AUDIENCE")
        if self.issuer:
            url = urlsplit(self.issuer)
            if (url.scheme != "https" or not url.hostname or
                    not url.hostname.endswith(".cloudflareaccess.com") or
                    url.netloc != url.hostname or url.path or url.query or url.fragment):
                raise ValueError("Invalid Cloudflare Access issuer; use the HTTPS team domain")
        for origin in self.origins:
            url = urlsplit(origin)
            if (url.scheme not in ("http", "https") or not url.hostname or
                    url.username or url.password or url.path or url.query or url.fragment):
                raise ValueError("Allowed origins must be exact origins without paths or wildcards")
            if origin not in LOCAL_ORIGINS and (not self.remote or url.scheme != "https"):
                raise ValueError("Remote origins require HTTPS and authentication")

    @classmethod
    def from_env(cls, mode=None):
        mode = mode or os.getenv("NURSIND_AUTH_MODE", "").strip()
        if not mode:
            mode = "proxy" if os.getenv("NURSIND_BACKEND_TOKEN") else (
                "access" if os.getenv("NURSIND_ACCESS_ISSUER") or os.getenv("NURSIND_ACCESS_AUDIENCE") else "local")
        if mode == "local":
            return cls()
        raw = os.getenv("NURSIND_ALLOWED_ORIGINS")
        origins = tuple(v.strip() for v in raw.split(",") if v.strip()) if raw is not None else LOCAL_ORIGINS
        if mode == "demo":
            token = os.getenv("NURSIND_DEMO_TOKEN", "")
            if not token:
                raise ValueError("Demo requires NURSIND_DEMO_TOKEN")
            if token == os.getenv("NURSIND_BACKEND_TOKEN"):
                raise ValueError("Use a separate demo token")
            return cls(origins, proxy_token=token, demo=True)
        if mode == "proxy":
            token = os.getenv("NURSIND_BACKEND_TOKEN", "")
            if not token:
                raise ValueError("Proxy authentication requires NURSIND_BACKEND_TOKEN")
            return cls(tuple(dict.fromkeys((*origins,*LOCAL_ORIGINS))), proxy_token=token)
        if mode != "access":
            raise ValueError("Unsupported NURSIND_AUTH_MODE")
        return cls(origins, os.getenv("NURSIND_ACCESS_ISSUER", "").strip().rstrip("/"),
                   os.getenv("NURSIND_ACCESS_AUDIENCE", "").strip())

    @property
    def remote(self):
        return bool(self.issuer or self.proxy_token)

    @property
    def credential_header(self):
        if self.demo:
            return "x-nursind-demo-token"
        return "x-nursind-backend-token" if self.proxy_token else "cf-access-jwt-assertion"

    def validate_bind(self, host):
        if not self.remote and host not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError("Non-loopback binding requires authentication")


class AccessVerifier:
    def __init__(self, settings):
        self.settings = settings
        self.keys = jwt.PyJWKClient(settings.issuer + "/cdn-cgi/access/certs", timeout=5)

    def __call__(self, token):
        if not token or len(token) > 16384:
            return False
        try:
            key = self.keys.get_signing_key_from_jwt(token)
            jwt.decode(token, key.key, algorithms=["RS256"], audience=self.settings.audience,
                       issuer=self.settings.issuer, options={"require": ["exp", "iss", "aud", "sub"]})
            return True
        except (jwt.PyJWTError, OSError, ValueError):
            return False


class ProxyVerifier:
    """Verify a dedicated server-to-server credential, never a browser password."""
    def __init__(self, settings):
        self.token = settings.proxy_token

    def __call__(self, token):
        return bool(self.token and isinstance(token, str) and
                    re.fullmatch(r"[a-f0-9]{64}", token) and
                    hmac.compare_digest(token, self.token))
