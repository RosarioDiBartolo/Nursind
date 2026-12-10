"""Optional, UI-only browser adapter. No private endpoints or quota workarounds."""
import asyncio
import re
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

from core.integration.automation.downloads import publish_csv

PROMPT = Path(__file__).with_name("prompt.md").read_text(encoding="utf-8").strip()
QUOTA = re.compile(r"usage limit|rate limit|quota (?:exceeded|exhausted)|"
                   r"limite di utilizzo|quota.*esaurita|try again later|riprova più tardi", re.I)


class ServicePaused(RuntimeError):
    """Stop new submissions; do not retry quota or service restrictions."""


def chat_url(url):
    parsed = urlparse(url)
    return (parsed.scheme == "https" and parsed.netloc == "chatgpt.com"
            and bool(re.search(r"/c/[a-zA-Z0-9-]+/?$", parsed.path)))


def project_url(url):
    parsed = urlparse(url)
    return (parsed.scheme == "https" and parsed.netloc == "chatgpt.com"
            and parsed.path.startswith("/g/") and parsed.path.rstrip("/").endswith("/project"))


async def check_quota(page):
    for alert in await page.get_by_role("alert").all():
        if await alert.is_visible() and QUOTA.search(await alert.inner_text()):
            raise ServicePaused("Limite o errore temporaneo del servizio")


async def dispatch(page, project, row, timeout_ms=120000):
    await page.goto(project, wait_until="domcontentloaded")
    composer = page.locator("#prompt-textarea")
    await composer.wait_for(state="visible", timeout=timeout_ms)
    await check_quota(page)
    upload = page.locator('input[type="file"]').first
    await upload.set_input_files(row["zip_path"], timeout=timeout_ms)
    await composer.fill(PROMPT)
    await page.get_by_text(Path(row["zip_path"]).name, exact=True).first.wait_for(
        state="visible", timeout=timeout_ms)
    send = page.get_by_test_id("send-button")
    await check_quota(page)
    # Playwright waits for the button to be enabled after the upload.
    await send.click(timeout=timeout_ms)
    await page.wait_for_url(lambda url: chat_url(str(url)), timeout=timeout_ms)
    user = page.locator('[data-message-author-role="user"]').last
    await user.wait_for(state="visible", timeout=timeout_ms)
    if PROMPT.splitlines()[0] not in await user.inner_text():
        raise RuntimeError("Invio non verificabile")
    await check_quota(page)
    # Confirm the turn was accepted, not just a newly allocated conversation.
    for _ in range(60):
        await check_quota(page)
        if (await page.get_by_test_id("stop-button").count()
                or await page.locator('[data-message-author-role="assistant"]').count()):
            return page.url
        await asyncio.sleep(1)
    raise RuntimeError("Generazione non confermata")


async def check(page, row, *, download_enabled=False):
    if not chat_url(row["chat_url"] or ""):
        raise ValueError("URL conversazione non valido")
    if page.url != row["chat_url"]:
        await page.goto(row["chat_url"], wait_until="domcontentloaded")
    user = page.locator('[data-message-author-role="user"]').last
    await user.wait_for(state="visible", timeout=60000)
    await check_quota(page)
    name = Path(row["csv_path"]).name
    assistant = page.locator('[data-message-author-role="assistant"]').last
    if not await assistant.count():
        return "RUNNING"
    link = assistant.get_by_role("link", name=name, exact=True)
    if not await link.count():
        link = assistant.get_by_role("button", name=name, exact=True)
    if not await link.count() or not await link.first.is_visible():
        return "RUNNING"
    if not download_enabled:
        # Operator can use the normal browser download; local watcher imports it.
        return "READY"
    with TemporaryDirectory(prefix="nursind-review-") as directory:
        async with page.expect_download(timeout=30000) as event:
            await link.first.click()
        download = await event.value
        if download.suggested_filename != name:
            raise ValueError("Nome del download inatteso")
        temporary = Path(directory) / name
        await download.save_as(temporary)
        if await download.failure():
            raise OSError("Download non completato")
        await asyncio.to_thread(publish_csv, temporary, row["csv_path"], row["zip_path"])
    return "COLLECTED"


@asynccontextmanager
async def browser_pool(profile, project, slots):
    """Dedicated profile, shared login, bounded number of tabs."""
    if not project_url(project):
        raise ValueError("Fornire l'URL del progetto ChatGPT esistente")
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("Installare playwright e il browser Chromium") from exc
    async with async_playwright() as driver:
        context = await driver.chromium.launch_persistent_context(
            str(profile), headless=False, accept_downloads=True)
        try:
            pages = list(context.pages)
            # This profile is reserved exclusively for this workflow.
            for extra in pages[slots:]:
                await extra.close()
            pages = pages[:slots]
            while len(pages) < slots:
                pages.append(await context.new_page())
            await pages[0].goto(project, wait_until="domcontentloaded")
            await pages[0].locator("#prompt-textarea").wait_for(state="visible", timeout=300000)
            yield pages
        finally:
            await context.close()
