"""Optional, UI-only browser adapter. No private endpoints or quota workarounds."""
import asyncio
import logging
import re
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse

from core.integration.automation.chrome_connection import (
    connected_tabs, foreground, local_endpoint, normal_click,
)
from core.integration.automation.downloads import wait_for_local_csv

logger = logging.getLogger(__name__)

PROMPT = Path(__file__).with_name("prompt.md").read_text(encoding="utf-8").strip()
QUOTA = re.compile(r"usage limit|rate limit|quota (?:exceeded|exhausted)|"
                   r"limite di utilizzo|quota.*esaurita|try again later|riprova più tardi", re.I)


class ServicePaused(RuntimeError):
    """Stop new submissions; do not retry quota or service restrictions."""


class DownloadFailed(RuntimeError):
    """CSV was recognized, but the download stage failed."""


def chat_url(url):
    parsed = urlparse(url)
    return (parsed.scheme == "https" and parsed.netloc == "chatgpt.com"
            and bool(re.search(r"/c/[a-zA-Z0-9-]+/?$", parsed.path)))


def project_url(url):
    parsed = urlparse(url)
    return (parsed.scheme == "https" and parsed.netloc == "chatgpt.com"
            and parsed.path.startswith("/g/") and parsed.path.rstrip("/").endswith("/project"))


VERIFICATION = re.compile(r"^\s*(?:just a moment|verify (?:that )?you are human|"
                          r"verifica (?:che tu sia umano|di essere umano)|"
                          r"checking your browser|security verification)"
                          r"[.!…\s]*$", re.I)


async def check_service(page):
    # Detect a visible verification/login challenge; never solve or dismiss it.
    location = urlparse(page.url)
    if (VERIFICATION.fullmatch(await page.title())
            or location.hostname != "chatgpt.com"
            or location.path.startswith("/auth/")):
        raise ServicePaused("Accesso o verifica richiesti: completa manualmente nel browser")
    frames = page.locator('iframe[title*="captcha" i], iframe[title*="challenge" i], '
                          'iframe[title*="security verification" i]')
    for frame in await frames.all():
        if await frame.is_visible():
            raise ServicePaused("CAPTCHA: completa manualmente nel browser")
    for notice in await page.get_by_text(VERIFICATION, exact=False).all():
        if await notice.is_visible():
            raise ServicePaused("Verifica richiesta: completa manualmente nel browser")
    for alert in await page.get_by_role("alert").all():
        if await alert.is_visible() and QUOTA.search(await alert.inner_text()):
            raise ServicePaused("Limite o errore temporaneo del servizio")


# Prefer the known composer, then visible editable controls with composer hints.
# Never select an arbitrary search box or edit a read-only conversation.
COMPOSER_SELECTORS = (
    '#prompt-textarea',
    '[contenteditable="true"][data-placeholder*="Nuova chat" i]',
    '[contenteditable="true"][data-placeholder*="New chat" i]',
    '[contenteditable="true"][aria-label*="Nuova chat" i]',
    '[contenteditable="true"][aria-label*="New chat" i]',
    'textarea[placeholder*="Nuova chat" i]',
    'textarea[placeholder*="New chat" i]',
    'main [contenteditable="true"][role="textbox"]',
    'main [contenteditable="true"]',
    'main textarea',
    'form [contenteditable="true"]',
    'form textarea',
)


async def find_composer(page, timeout_ms=60000):
    """Locate a unique visible editable composer; report only structural counts."""
    deadline = asyncio.get_running_loop().time() + timeout_ms / 1000
    counts = {}
    while True:
        await check_service(page)
        for selector in COMPOSER_SELECTORS:
            matches = page.locator(selector)
            editable = []
            for item in await matches.all():
                if await item.is_visible() and await item.is_editable():
                    editable.append(item)
            counts[selector] = len(editable)
            if len(editable) == 1:
                logger.info("Chrome CDP | composer individuato | selettore=%s", selector)
                return editable[0]
            if len(editable) > 1:
                # A higher-priority selector is ambiguous: do not guess.
                break
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            logger.warning("Chrome CDP | composer non individuato | candidati editabili=%s", counts)
            raise ServicePaused("Composer non disponibile o ambiguo: verifica il campo "
                                "di scrittura nella scheda aperta")
        await asyncio.sleep(min(1, remaining))


SEND_SELECTORS = (
    'button[type="submit"][aria-label="Invia"]',
    'button[type="submit"][aria-label="Send"]',
    'button[type="submit"][aria-label="Send message"]',
    'button[data-testid="send-button"]',
)


async def wait_send_button(page, timeout_ms=120000):
    """Wait for a unique visible and enabled normal submit control."""
    deadline = asyncio.get_running_loop().time() + timeout_ms / 1000
    counts = {}
    while True:
        await check_service(page)
        for selector in SEND_SELECTORS:
            visible = [item for item in await page.locator(selector).all()
                       if await item.is_visible()]
            counts[selector] = len(visible)
            if len(visible) > 1:
                break
            if len(visible) == 1:
                if await visible[0].is_enabled():
                    logger.info("Chrome CDP | pulsante invio attivo | selettore=%s", selector)
                    return visible[0]
                break
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            logger.warning("Chrome CDP | invio non disponibile | pulsanti visibili=%s", counts)
            raise ServicePaused("Pulsante di invio non disponibile, disabilitato o ambiguo")
        await asyncio.sleep(min(1, remaining))


async def dispatch(page, project, row, timeout_ms=120000, *, on_url=None):
    try:
        return await _dispatch(page, project, row, timeout_ms, on_url=on_url)
    except ServicePaused:
        raise
    except Exception:
        await check_service(page)
        raise


async def _dispatch(page, project, row, timeout_ms, *, on_url=None):
    await page.goto(project, wait_until="domcontentloaded")
    composer = await find_composer(page, timeout_ms=timeout_ms)
    upload = page.locator('input[type="file"]').first
    logger.info("Review dispatch | %s | caricamento ZIP", row["name"])
    async with foreground(page, row["name"], "preparazione invio"):
        await check_service(page)
        await upload.set_input_files(row["zip_path"], timeout=timeout_ms)
        await composer.fill(PROMPT)
    logger.info("Review dispatch | %s | prompt inserito; verifica allegato", row["name"])
    await page.get_by_text(Path(row["zip_path"]).name, exact=True).first.wait_for(
        state="visible", timeout=timeout_ms)
    logger.info("Review dispatch | %s | allegato visibile; attesa pulsante attivo", row["name"])
    await wait_send_button(page, timeout_ms)
    async with foreground(page, row["name"], "invio"):
        # Resolve again after acquiring focus; the UI may have changed.
        send = await wait_send_button(page, min(timeout_ms, 15000))
        await check_service(page)
        await normal_click(send, row["name"], "invio", timeout=timeout_ms)
    logger.info("Review dispatch | %s | click invio; attesa URL chat", row["name"])
    try:
        await page.wait_for_url(lambda url: chat_url(str(url)), timeout=timeout_ms)
    except Exception:
        await check_service(page)
        raise
    url = page.url
    if on_url is not None:
        on_url(url)
    logger.info("Review dispatch | %s | URL chat registrato; verifica messaggio", row["name"])
    await confirm_turn(page, row, timeout_ms=min(timeout_ms, 30000))
    return url


async def visible_sent_prompt(page):
    """Match the submitted prompt in the rendered conversation, not its draft."""
    first_line = PROMPT.splitlines()[0]
    for item in await page.get_by_text(first_line, exact=False).all():
        if await item.is_visible() and await item.evaluate(
                """el => !el.closest('form, [contenteditable="true"], [role="textbox"]')"""):
            return True
    return False


async def confirm_turn(page, row, *, timeout_ms):
    deadline = asyncio.get_running_loop().time() + timeout_ms / 1000
    while True:
        await check_service(page)
        # A visible submitted prompt in a newly opened conversation confirms
        # acceptance even when a generation indicator is not exposed.
        if await visible_sent_prompt(page):
            logger.info("Review dispatch | %s | messaggio inviato confermato", row["name"])
            return
        if asyncio.get_running_loop().time() >= deadline:
            raise RuntimeError("URL registrato, messaggio non confermato: verifica manuale")
        await asyncio.sleep(1)


async def check(page, row, *, download_enabled=False, downloads=None):
    try:
        return await _check(page, row, download_enabled=download_enabled, downloads=downloads)
    except ServicePaused:
        raise
    except Exception:
        await check_service(page)
        raise


def csv_link_name(name):
    """Match the exact expected filename with known accessible-name prefixes."""
    return re.compile(
        r"^\s*(?:(?:Open|Apri)\s+)?(?:(?:Scarica|Download)\s+)?"
        + re.escape(name) + r"[\s\u2060]*$",
        re.IGNORECASE,
    )


async def find_csv_link(page, name):
    """Use accessible roles, including rendered span[role=link] controls."""
    pattern = csv_link_name(name)
    for role in ("link", "button"):
        visible = [item for item in await page.get_by_role(role, name=pattern).all()
                   if await item.is_visible()]
        if len(visible) > 1:
            raise RuntimeError("Più controlli CSV visibili: verifica manuale")
        if visible:
            return visible[0]
    return None


async def find_csv_preview(page, name):
    """The file-card overlay reveals the download action on mouse hover."""
    label = re.compile(
        r"^(?:Apri l['’]anteprima di|Open preview of|Open preview for)\s+"
        + re.escape(name) + r"$", re.I)
    visible = [item for item in await page.get_by_role("button", name=label).all()
               if await item.is_visible()]
    if len(visible) > 1:
        raise RuntimeError("Più anteprime CSV visibili: verifica manuale")
    return visible[0] if visible else None


async def reveal_download_button(page, row, name):
    preview = await find_csv_preview(page, name)
    if preview is None:
        logger.info("Review watcher | %s | anteprima CSV non visibile", row["name"])
        return None
    await check_service(page)
    logger.info("Review watcher | %s | hover anteprima CSV", row["name"])
    await preview.hover(timeout=15000)
    await asyncio.sleep(0.5)
    return await find_download_button(page)


async def find_download_button(page):
    """Select the direct download action only when it is unambiguous."""
    label = re.compile(r"^(?:Scarica file|Download file)$", re.I)
    visible = [item for item in await page.get_by_role("button", name=label).all()
               if await item.is_visible()]
    if len(visible) != 1:
        logger.info("Review watcher | pulsanti Scarica file visibili=%d; download manuale",
                    len(visible))
        return None
    if not await visible[0].is_enabled():
        logger.info("Review watcher | pulsante Scarica file disabilitato; download manuale")
        return None
    return visible[0]


def local_download_started(source):
    return source.exists() or source.with_name(source.name + ".crdownload").exists()


async def click_download_control(page, row, source, *, preview_delay=2):
    """Keep both preview clicks in the same foreground tab."""
    if local_download_started(source):
        return True
    async with foreground(page, row["name"], "download"):
        return await _click_download_control(page, row, source, preview_delay=preview_delay)


async def _click_download_control(page, row, source, *, preview_delay):
    if local_download_started(source):
        return True
    button = await reveal_download_button(page, row, source.name)
    if button is None:
        return False
    await check_service(page)
    if local_download_started(source):
        return True
    logger.info("Review watcher | %s | Scarica file | Enter 1/2", row["name"])
    await normal_click(button, row["name"], "download 1/2", timeout=15000, key="Enter")
    # A direct download needs no second click. Allow the preview to render
    # and Chrome to create the target file or its matching partial first.
    await asyncio.sleep(preview_delay)
    await check_service(page)
    if local_download_started(source):
        logger.info("Review watcher | %s | download già avviato", row["name"])
        return True
    if page.url.rstrip("/") != row["chat_url"].rstrip("/"):
        raise RuntimeError("Conversazione cambiata dopo il primo click")
    button = await find_download_button(page)
    if button is None:
        button = await reveal_download_button(page, row, source.name)
    if button is None:
        # The first click may already have initiated a delayed download.
        # Wait for the file; do not click any ambiguous control.
        return True
    await check_service(page)
    if local_download_started(source):
        return True
    logger.info("Review watcher | %s | Scarica file | Enter 2/2", row["name"])
    await normal_click(button, row["name"], "download 2/2", timeout=15000, key="Enter")
    return True


async def generation_visible(page):
    """Positive evidence only; absence is not proof of completion."""
    controls = page.locator(
        'button[data-testid="stop-button"], '
        'button[aria-label="Stop generating" i], '
        'button[aria-label="Interrompi generazione" i], '
        'button[aria-label="Interrompi" i]'
    )
    for item in await controls.all():
        if await item.is_visible():
            return True
    return False


async def wait_review_evidence(page, row, name, *, timeout=20, interval=1):
    """Wait for rendered conversation evidence, not just DOMContentLoaded."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        await check_service(page)
        if page.url.rstrip("/") != row["chat_url"].rstrip("/"):
            raise RuntimeError("Conversazione diversa dall'URL registrato")
        link = await find_csv_link(page, name)
        if link is None:
            link = await find_csv_preview(page, name)
        generating = await generation_visible(page)
        remaining = deadline - asyncio.get_running_loop().time()
        if link is not None or generating or remaining <= 0:
            return link, generating
        await asyncio.sleep(min(interval, remaining))


async def _check(page, row, *, download_enabled=False, downloads=None):
    if not chat_url(row["chat_url"] or ""):
        raise ValueError("URL conversazione non valido")
    navigated = page.url.rstrip("/") != row["chat_url"].rstrip("/")
    if navigated:
        logger.info("Review watcher | %s | apertura chat; attesa rendering", row["name"])
        await page.goto(row["chat_url"], wait_until="domcontentloaded")
    await check_service(page)
    if page.url.rstrip("/") != row["chat_url"].rstrip("/"):
        raise RuntimeError("Conversazione diversa dall'URL registrato")
    name = Path(row["csv_path"]).name
    # The registered conversation and exact filename identify the expected output.
    # Do not gate on obsolete assistant/user DOM attributes.
    # A newly opened conversation may hydrate asynchronously. Bound the initial
    # wait without depending on network-idle (streaming may keep it busy).
    link, generating = await wait_review_evidence(
        page, row, name, timeout=20 if navigated else 0)
    if navigated:
        logger.info("Review watcher | %s | rendering verificato | CSV=%s | generazione=%s",
                    row["name"], link is not None, generating)
    if generating:
        logger.info("Review watcher | %s | generazione visibile; CSV presente=%s",
                    row["name"], link is not None)
        return "RUNNING"
    if link is None:
        logger.info("Review watcher | %s | CSV non visibile; fine generazione non verificata",
                    row["name"])
        return "RUNNING"
    logger.info("Review watcher | %s | link CSV riconosciuto", row["name"])
    if not download_enabled:
        # Operator can use the normal browser download; local watcher imports it.
        return "READY"
    if downloads is None:
        raise ValueError("Cartella download non configurata")
    directory = Path(downloads)
    if not directory.is_dir():
        raise ValueError("Cartella download inesistente")
    source = directory / name
    try:
        if not await click_download_control(page, row, source):
            return "READY"
        logger.info("Review watcher | %s | attesa CSV nella cartella download", row["name"])
        count = await wait_for_local_csv(directory, row["csv_path"], row["zip_path"])
    except ServicePaused:
        raise
    except Exception as exc:
        raise DownloadFailed("Download CSV non completato") from exc
    logger.info("Review watcher | %s | CSV acquisito | righe=%d", row["name"], count)
    return "COLLECTED"


@asynccontextmanager
async def browser_pool(project, slots, *, endpoint=None, user_data_dir=None):
    """Connect to Chrome already running, using its current login session."""
    if not project_url(project):
        raise ValueError("Fornire l'URL del progetto ChatGPT esistente")
    address = local_endpoint(endpoint, user_data_dir)
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("Installare playwright >=1.60") from exc
    async with async_playwright() as driver:
        async with connected_tabs(driver, address, slots) as tabs:
            page = tabs.pages[0]
            await page.goto(project, wait_until="domcontentloaded")
            await page.bring_to_front()
            await check_service(page)
            logger.info("Chrome CDP | verifica accesso e disponibilità del progetto")
            await find_composer(page, timeout_ms=60000)
            yield tabs
