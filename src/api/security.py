"""Fail-closed configuration and Cloudflare Access JWT validation."""
from dataclasses import dataclass
import os
from urllib.parse import urlsplit

import jwt


LOCAL_ORIGINS = ("http://localhost:5173", "http://127.0.0.1:5173",
                 "http://localhost:8765", "http://127.0.0.1:8765")


@dataclass(frozen=True)
class SecuritySettings:
    origins: tuple[str, ...] = LOCAL_ORIGINS
    issuer: str = ""
    audience: str = ""

    def __post_init__(self):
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
            if origin not in LOCAL_ORIGINS and (not self.issuer or url.scheme != "https"):
                raise ValueError("Remote origins require HTTPS and Cloudflare Access")

    @classmethod
    def from_env(cls):
        raw = os.getenv("NURSIND_ALLOWED_ORIGINS")
        origins = tuple(v.strip() for v in raw.split(",") if v.strip()) if raw is not None else LOCAL_ORIGINS
        return cls(origins, os.getenv("NURSIND_ACCESS_ISSUER", "").strip().rstrip("/"),
                   os.getenv("NURSIND_ACCESS_AUDIENCE", "").strip())

    @property
    def remote(self):
        return bool(self.issuer)

    def validate_bind(self, host):
        if not self.remote and host not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError("Non-loopback binding requires Cloudflare Access")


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
