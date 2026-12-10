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

from core.integration.automation.pacing import navigation_pacing, wait_navigation_slot

logger = logging.getLogger(__name__)

PROMPT = Path(__file__).with_name("prompt.md").read_text(encoding="utf-8").strip()
QUOTA = re.compile(r"usage limit|rate limit|quota (?:exceeded|exhausted)|"
                   r"limite di utilizzo|quota.*esaurita|try again later|riprova più tardi", re.I)


class ServicePaused(RuntimeError):
    """Stop new submissions; do not retry quota or service restrictions."""


async def navigate(page, url):
    """Pace explicit navigations and stop on an explicit access/rate refusal."""
    await wait_navigation_slot()
    response = await page.goto(url, wait_until="domcontentloaded")
    if response is not None and response.status in (403, 429):
        raise ServicePaused(f"Navigazione rifiutata dal servizio (HTTP {response.status})")
    return response


class AmbiguousCsvControl(RuntimeError):
    """More than one visible control matches the expected file."""


class ConversationChanged(RuntimeError):
    """The registered conversation is no longer selected."""


CHAT_HYDRATION_SECONDS = 12


def conversation_id(url):
    """Recognize the same ChatGPT conversation across project and canonical URLs."""
    parsed = urlparse(url or "")
    if parsed.scheme != "https" or parsed.netloc != "chatgpt.com":
        return None
    match = re.search(r"/c/([a-zA-Z0-9-]+)/?$", parsed.path)
    return match.group(1) if match else None


def chat_url(url):
    return conversation_id(url) is not None


def same_conversation(expected, actual):
    expected_id = conversation_id(expected)
    return expected_id is not None and expected_id == conversation_id(actual)


def conversation_route(url):
    """Diagnostic route category only: never log IDs, queries or document text."""
    if conversation_id(url):
        return "project_chat" if urlparse(url).path.startswith("/g/") else "chat"
    parsed = urlparse(url or "")
    if parsed.scheme != "https" or parsed.netloc != "chatgpt.com":
        return "external_or_blank"
    if parsed.path.startswith("/auth/"):
        return "auth"
    if parsed.path.startswith("/g/"):
        return "project_or_gpt"
    return "other_chatgpt"


def require_conversation(page, row, phase):
    expected, actual = row["chat_url"], page.url
    if not same_conversation(expected, actual):
        logger.warning("Review browser | %s | identita chat diversa | fase=%s | "
                       "attesa=%s | osservata=%s | id_osservato=%s",
                       row["name"], phase, conversation_route(expected),
                       conversation_route(actual),
                       "diverso" if conversation_id(actual) else "assente")
        raise ConversationChanged("Conversazione diversa dall'identificativo registrato")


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
    await navigate(page, project)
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


async def check(page, row):
    try:
        return await _check(page, row)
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
            raise AmbiguousCsvControl("Più controlli CSV visibili: verifica manuale")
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
        raise AmbiguousCsvControl("Più anteprime CSV visibili: verifica manuale")
    return visible[0] if visible else None


async def find_download_button(panel):
    """Select the direct download action only when it is unambiguous."""
    label = re.compile(r"^(?:Scarica|Download)(?: file)?$", re.I)
    visible = [item for item in await panel.get_by_role("button", name=label).all()
               if await item.is_visible()]
    if len(visible) != 1:
        logger.debug("Review watcher | pulsanti Scarica file visibili=%d; download manuale",
                    len(visible))
        return None
    if not await visible[0].is_enabled():
        logger.debug("Review watcher | pulsante Scarica file disabilitato; download manuale")
        return None
    return visible[0]


def local_download_started(source):
    return source.exists() or source.with_name(source.name + ".crdownload").exists()


async def click_download_control(page, row, source, *, viewer_timeout=10):
    """Open the named file once and use only its own viewer download action."""
    if local_download_started(source):
        return True
    async with foreground(page, row["name"], "download"):
        await check_service(page)
        require_conversation(page, row, "prima del download")
        panel = page.get_by_role("tabpanel", name=source.name, exact=True)
        if local_download_started(source):
            return True
        if not await panel.is_visible():
            control = await find_csv_link(page, source.name)
            if control is None:
                control = await find_csv_preview(page, source.name)
            if control is None or not await control.is_enabled():
                return False
            require_conversation(page, row, "apertura CSV")
            await normal_click(control, row["name"], "apertura CSV", timeout=10000)
            deadline = asyncio.get_running_loop().time() + viewer_timeout
            while not await panel.is_visible():
                await check_service(page)
                require_conversation(page, row, "attesa visualizzatore")
                if local_download_started(source):
                    return True
                if asyncio.get_running_loop().time() >= deadline:
                    await check_service(page)
                    logger.info("Review watcher | %s | pannello assente, attesa download diretto",
                                row["name"])
                    return True
                await asyncio.sleep(0.25)
        deadline = asyncio.get_running_loop().time() + viewer_timeout
        while True:
            await check_service(page)
            require_conversation(page, row, "visualizzatore")
            if local_download_started(source):
                return True
            button = await find_download_button(panel)
            if button is not None:
                break
            if asyncio.get_running_loop().time() >= deadline:
                logger.warning("Review download | %s | pulsante assente, ambiguo o disabilitato",
                               row["name"])
                return False
            await asyncio.sleep(0.25)
        if local_download_started(source):
            return True
        require_conversation(page, row, "click download")
        await normal_click(button, row["name"], "Scarica dal visualizzatore", timeout=10000)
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


async def _check(page, row):
    if not chat_url(row["chat_url"] or ""):
        raise ValueError("URL conversazione non valido")
    url = row["chat_url"]
    navigating = not same_conversation(url, page.url)
    if navigating:
        await navigate(page, url)
    name = Path(row["csv_path"]).name
    # A project chat may redirect to its canonical route. Never inspect a
    # different chat while waiting for the registered identity to appear.
    clock = asyncio.get_running_loop().time
    deadline = clock() + (CHAT_HYDRATION_SECONDS if navigating else 0)
    redirect_logged = False
    while True:
        await check_service(page)
        if not same_conversation(url, page.url):
            if clock() >= deadline:
                require_conversation(page, row, "navigazione")
            if not redirect_logged:
                logger.info("Review watcher | %s | attesa stabilizzazione URL | attesa=%s | "
                            "osservata=%s", row["name"], conversation_route(url),
                            conversation_route(page.url))
                redirect_logged = True
            await asyncio.sleep(min(0.5, max(0, deadline - clock())))
            continue
        if redirect_logged:
            logger.info("Review watcher | %s | identificativo conversazione confermato",
                        row["name"])
            redirect_logged = False
        try:
            link = await find_csv_link(page, name)
            if link is None:
                link = await find_csv_preview(page, name)
        except AmbiguousCsvControl:
            if clock() >= deadline:
                raise
            await asyncio.sleep(0.5)
            continue
        generating = await generation_visible(page)
        # Async DOM reads can span a route change; discard evidence rather
        # than accepting a control observed in another conversation.
        if not same_conversation(url, page.url):
            if clock() >= deadline:
                require_conversation(page, row, "lettura CSV")
            await asyncio.sleep(min(0.5, max(0, deadline - clock())))
            continue
        if generating or link is not None or clock() >= deadline:
            break
        await asyncio.sleep(0.5)
    if generating:
        logger.info("Review watcher | %s | generazione visibile; CSV presente=%s",
                    row["name"], link is not None)
        return "RUNNING"
    if link is None:
        logger.info("Review watcher | %s | CSV non visibile; fine generazione non verificata",
                    row["name"])
        return "RUNNING"
    logger.info("Review watcher | %s | link CSV riconosciuto", row["name"])
    return "READY"


@asynccontextmanager
async def download_tab(anchor, row, source):
    """Keep the transfer alive without navigating any watcher or personal tab."""
    if local_download_started(source):
        yield True
        return
    page = await anchor.context.new_page()
    retain = False
    try:
        logger.info("Review download | %s | verifica conversazione", row["name"])
        deadline = asyncio.get_running_loop().time() + 30
        while await check(page, row) != "READY":
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError("CSV non visibile nella scheda download")
            await asyncio.sleep(0.5)
        yield await click_download_control(page, row, source)
    except ServicePaused:
        retain = True
        raise
    finally:
        if not retain:
            try:
                await page.close()
            except Exception:
                logger.warning("Review download | %s | chiusura scheda fallita", row["name"])


@asynccontextmanager
async def browser_pool(project, slots, *, endpoint=None, user_data_dir=None,
                       foreground_enabled=False, navigation_delay=0):
    """Connect to Chrome already running, using its current login session."""
    if not project_url(project):
        raise ValueError("Fornire l'URL del progetto ChatGPT esistente")
    address = local_endpoint(endpoint, user_data_dir)
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("Installare playwright >=1.60") from exc
    async with async_playwright() as driver:
        async with connected_tabs(driver, address, slots,
                                  foreground_enabled=foreground_enabled) as tabs:
            with navigation_pacing(navigation_delay):
                page = tabs.pages[0]
                await navigate(page, project)
                async with foreground(page, "progetto", "verifica iniziale"):
                    await check_service(page)
                    logger.info("Chrome CDP | verifica accesso e disponibilità del progetto")
                    await find_composer(page, timeout_ms=60000)
                yield tabs
