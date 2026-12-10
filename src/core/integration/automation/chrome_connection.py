"""Attach to an explicitly enabled, local Chrome DevTools session."""
import logging
import os
import re
import sys
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

logger = logging.getLogger(__name__)


def default_user_data_dir():
    if sys.platform == "win32":
        return Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local")) / "Google/Chrome/User Data"
    if sys.platform == "darwin":
        return Path.home() / "Library/Application Support/Google/Chrome"
    config = Path(os.environ.get("CHROME_CONFIG_HOME",
                                 os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")))
    return Path(os.environ.get("CHROME_USER_DATA_DIR", config / "google-chrome"))


def local_endpoint(endpoint=None, user_data_dir=None):
    """Discover the endpoint published by Chrome, or accept a local override."""
    if endpoint is None:
        path = Path(user_data_dir or default_user_data_dir()) / "DevToolsActivePort"
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            raise RuntimeError("Chrome non disponibile: abilita il debug remoto in "
                               "chrome://inspect/#remote-debugging (Chrome 144+)") from exc
        if (len(lines) < 2 or not lines[0].isdigit()
                or not re.fullmatch(r"/devtools/browser/[A-Za-z0-9-]+", lines[1])):
            raise ValueError("DevToolsActivePort non valido")
        endpoint = f"ws://127.0.0.1:{lines[0]}{lines[1]}"
    parsed = urlparse(endpoint)
    if (parsed.scheme not in ("http", "ws") or parsed.hostname not in
            ("127.0.0.1", "localhost", "::1") or parsed.username or parsed.password
            or parsed.query or parsed.fragment or not parsed.port):
        raise ValueError("Endpoint CDP non valido: consentito solo il debug locale")
    if parsed.scheme == "ws" and not re.fullmatch(r"/devtools/browser/[A-Za-z0-9-]+", parsed.path):
        raise ValueError("Endpoint WebSocket CDP non valido")
    if parsed.scheme == "http" and parsed.path not in ("", "/"):
        raise ValueError("Endpoint HTTP CDP non valido")
    return endpoint


@dataclass
class ManagedTabs:
    pages: list = field(default_factory=list)
    # Keep visible tabs after pauses, manual downloads and ambiguous results.
    retain: bool = True

    async def close_owned(self):
        for page in self.pages:
            try:
                if not page.is_closed() and (not self.retain or page.url == "about:blank"):
                    await page.close()
            except Exception:
                logger.warning("Impossibile chiudere una scheda gestita")


@asynccontextmanager
async def connected_tabs(driver, endpoint, slots):
    """Create only our own tabs. Never navigate or close pre-existing tabs."""
    if not 1 <= slots <= 10:
        raise ValueError("Numero schede ammesso: 1–10")
    logger.info("Chrome CDP | connessione locale; autorizza la richiesta di Chrome")
    try:
        # Keep the ordinary browser settings (including download preferences).
        browser = await driver.chromium.connect_over_cdp(
            endpoint, timeout=120000, no_defaults=True)
    except TypeError as exc:
        raise RuntimeError("Aggiornare Playwright a una versione >=1.60") from exc
    except Exception as exc:
        raise RuntimeError("Connessione Chrome non riuscita: verifica il debug remoto "
                           "e autorizza la richiesta nel browser") from exc
    tabs = ManagedTabs()
    try:
        if not browser.contexts:
            raise RuntimeError("Chrome non ha un contesto predefinito disponibile")
        context = browser.contexts[0]
        for _ in range(slots):
            tabs.pages.append(await context.new_page())
        logger.info("Chrome CDP | connesso | schede gestite=%d", len(tabs.pages))
        yield tabs
    finally:
        try:
            await tabs.close_owned()
        finally:
            # For a connected (not launched) browser, close disconnects the client.
            # Do not close the default context, which belongs to the operator.
            await browser.close()
