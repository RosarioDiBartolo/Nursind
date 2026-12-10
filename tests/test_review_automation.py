"""Offline queue, identity, scheduling and non-overwriting publication regressions."""
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from zipfile import ZipFile

import pytest

from core.integration.automation import queue as queue_module
from core.integration.automation.downloads import check_csv, publish_csv, reconcile
from core.integration.automation.orchestrator import operate
from core.integration.automation.queue import Queue
from core.pipeline.progress import progress_operation


def package(tmp_path, name):
    folder = tmp_path / name
    folder.mkdir()
    path = folder / (name + ".zip")
    with ZipFile(path, "w") as archive:
        archive.writestr(name + ".csv", "page_ref,revision,target\n")
        archive.writestr("manifest.json", json.dumps({"pages": [
            {"page_ref": name, "revision": "r1"}]}))
    return dict(batch_id=name, name=name, zip=str(path))


@pytest.fixture
def journal(tmp_path, monkeypatch):
    entries = [package(tmp_path, "batch_1"), package(tmp_path, "batch_2")]
    monkeypatch.setattr(queue_module, "status", lambda *a, **k: {"batches": entries})
    queue = Queue(tmp_path / "queue.sqlite")
    queue.sync(tmp_path, "LOT")
    yield queue
    queue.close()


def test_atomic_claim_and_recovery(journal):
    first = journal.claim()
    second = journal.claim()
    assert first[1]["batch_id"] != second[1]["batch_id"]
    assert journal.claim() is None
    journal.submitted(first[1]["batch_id"], "https://chatgpt.com/c/first", 0)
    assert journal.claim()[0] == "check"
    journal.recover()
    assert {row["state"] for row in journal.rows()} == {"RUNNING", "UNCERTAIN"}
    assert journal.claim()[0] == "check"


def test_inflight_limit(journal):
    assert journal.claim(max_inflight=1)
    assert journal.claim(max_inflight=1) is None


def test_publish_and_preserve_existing(journal, tmp_path):
    row = journal.rows()[0]
    source = tmp_path / "download.csv"
    source.write_text("page_ref,revision,target\nbatch_1,r1,event:x\n")
    assert publish_csv(source, row["csv_path"], row["zip_path"]) == 1
    original = Path(row["csv_path"]).read_bytes()
    source.write_text("page_ref,revision,target\nbatch_1,r1,event:y\n")
    with pytest.raises(ValueError):
        publish_csv(source, row["csv_path"], row["zip_path"])
    assert Path(row["csv_path"]).read_bytes() == original
    reconcile(journal)
    assert journal.rows()[0]["state"] == "COLLECTED"


def test_wrong_batch_and_empty_submission(journal, tmp_path):
    row = journal.rows()[0]
    source = tmp_path / "download.csv"
    source.write_text("page_ref,revision,target\nbatch_2,r1,event:x\n")
    with pytest.raises(ValueError):
        check_csv(source, row["zip_path"])
    source.write_text("page_ref,revision,target\n")
    assert publish_csv(source, row["csv_path"], row["zip_path"]) == 0


def test_resume_does_not_duplicate(journal, tmp_path):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 60)
    journal.sync(tmp_path, "LOT")
    assert journal.claim()[1]["batch_id"] != row["batch_id"]
    assert len(journal.rows()) == 2


@pytest.mark.parametrize("dispatch_workers", [1, 2])
@pytest.mark.parametrize("dispatch_limit", [None, 1])
def test_two_workers_dispatch_and_collect(journal, dispatch_workers, dispatch_limit):
    class Backend:
        sent = []
        checks = {}

        async def dispatch(self, page, project, row, *, on_url=None):
            self.sent.append(row["name"])
            await asyncio.sleep(0)
            return "https://chatgpt.com/c/" + row["name"]

        async def check(self, page, row):
            name = row["name"]
            self.checks[name] = self.checks.get(name, 0) + 1
            if self.checks[name] == 1:
                return "RUNNING"
            Path(row["csv_path"]).write_text("page_ref,revision,target\n")
            return "COLLECTED"

    backend = Backend()
    with progress_operation("synthetic orchestration") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object() for _ in range(dispatch_workers + 1)],
            project="synthetic", downloads=None, delay=0, interval=0.01,
            max_wait=60, max_inflight=2, dispatch_workers=dispatch_workers, download_enabled=True,
            progress=progress, backend=backend, dispatch_limit=dispatch_limit), timeout=8))
    if dispatch_limit == 1:
        assert backend.sent == ["batch_1"]
        assert journal.summary()["counts"] == {"COLLECTED": 1, "PENDING": 1}
        assert journal.rows()[1]["attempts"] == 0
    else:
        assert sorted(backend.sent) == ["batch_1", "batch_2"]
        assert journal.summary()["counts"] == {"COLLECTED": 2}


def test_cdp_discovery_is_local(tmp_path):
    from core.integration.automation.chrome_connection import local_endpoint

    (tmp_path / "DevToolsActivePort").write_text("9222\n/devtools/browser/abc-123\n")
    assert local_endpoint(user_data_dir=tmp_path) == "ws://127.0.0.1:9222/devtools/browser/abc-123"
    assert local_endpoint("http://127.0.0.1:9222") == "http://127.0.0.1:9222"
    with pytest.raises(ValueError):
        local_endpoint("http://example.org:9222")
    with pytest.raises(ValueError):
        local_endpoint("ws://127.0.0.1:9222/devtools/page/abc")
    with pytest.raises(RuntimeError):
        local_endpoint(user_data_dir=tmp_path / "missing")


@pytest.mark.parametrize("retain", [False, True])
def test_cdp_preserves_personal_tabs(retain):
    from types import SimpleNamespace
    from core.integration.automation.chrome_connection import connected_tabs

    class Page:
        def __init__(self, url):
            self.url = url
            self.closed = False

        def is_closed(self):
            return self.closed

        async def close(self):
            self.closed = True

    personal = Page("https://example.org")
    owned = []

    async def new_page():
        page = Page("about:blank")
        owned.append(page)
        return page

    context = SimpleNamespace(pages=[personal], new_page=new_page)
    disconnected = []

    async def close():
        disconnected.append(True)

    async def connect(endpoint, **kwargs):
        assert kwargs["no_defaults"] is True
        return SimpleNamespace(contexts=[context], close=close)

    driver = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=connect))

    async def scenario():
        async with connected_tabs(driver, "http://127.0.0.1:9222", 2) as tabs:
            assert tabs.pages == owned
            tabs.pages[0].url = "https://chatgpt.com/c/example"
            tabs.retain = retain

    asyncio.run(scenario())
    assert not personal.closed
    assert owned[0].closed is not retain
    assert owned[1].closed
    assert disconnected == [True]


def test_verification_stops_worker():
    from core.integration.automation.browser import ServicePaused, check_service

    class Challenge:
        url = "https://chatgpt.com/"

        async def title(self):
            return "Just a moment..."

    with pytest.raises(ServicePaused):
        asyncio.run(check_service(Challenge()))


@pytest.mark.parametrize("selector_index", [0, 1, 7, 9])
def test_composer_fallback(monkeypatch, selector_index):
    from core.integration.automation import browser
    from types import SimpleNamespace

    class Field:
        async def is_visible(self):
            return True

        async def is_editable(self):
            return True

    field = Field()
    selected = browser.COMPOSER_SELECTORS[selector_index]

    class Page:
        def locator(self, selector):
            async def all_matches():
                return [field] if selector == selected else []
            return SimpleNamespace(all=all_matches)

    async def no_challenge(page):
        pass

    monkeypatch.setattr(browser, "check_service", no_challenge)
    assert asyncio.run(browser.find_composer(Page(), timeout_ms=0)) is field


def test_composer_refuses_ambiguous_fields(monkeypatch):
    from core.integration.automation import browser
    from types import SimpleNamespace

    class Field:
        async def is_visible(self):
            return True

        async def is_editable(self):
            return True

    class Page:
        def locator(self, selector):
            async def all_matches():
                return [Field(), Field()] if selector == browser.COMPOSER_SELECTORS[0] else [Field()]
            return SimpleNamespace(all=all_matches)

    async def no_challenge(page):
        pass

    monkeypatch.setattr(browser, "check_service", no_challenge)
    with pytest.raises(browser.ServicePaused):
        asyncio.run(browser.find_composer(Page(), timeout_ms=0))


def test_retry_unsent_requires_uncertain_without_url(journal):
    row = journal.claim()[1]
    journal.recover()
    journal.retry_unsent(row["name"])
    assert journal.rows()[0]["state"] == "PENDING"
    assert journal.rows()[0]["attempts"] == 1
    with pytest.raises(ValueError):
        journal.retry_unsent(row["name"])
    journal.claim()
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 60)
    journal.mark(row["batch_id"], "UNCERTAIN")
    with pytest.raises(ValueError):
        journal.retry_unsent(row["name"])


@pytest.mark.parametrize("enabled", [True, False])
def test_send_requires_enabled_button(monkeypatch, enabled):
    from core.integration.automation import browser
    from types import SimpleNamespace

    class Button:
        async def is_visible(self):
            return True

        async def is_enabled(self):
            return enabled

    button = Button()

    class Page:
        def locator(self, selector):
            async def all_matches():
                return [button] if selector == 'button[type="submit"][aria-label="Invia"]' else []
            return SimpleNamespace(all=all_matches)

    async def no_challenge(page):
        pass

    monkeypatch.setattr(browser, "check_service", no_challenge)
    if enabled:
        assert asyncio.run(browser.wait_send_button(Page(), 0)) is button
    else:
        with pytest.raises(browser.ServicePaused):
            asyncio.run(browser.wait_send_button(Page(), 0))


def test_url_survives_unconfirmed_dispatch(journal):
    from core.integration.automation.dispatcher import dispatch_batch

    class Backend:
        async def dispatch(self, page, project, row, *, on_url):
            on_url("https://chatgpt.com/c/first")
            raise RuntimeError("confirmation missing")

    row = journal.claim()[1]
    assert not asyncio.run(dispatch_batch(journal, Backend(), None, None, row, 0))
    journal.recover()
    stored = journal.rows()[0]
    assert stored["state"] == "UNCERTAIN"
    assert stored["chat_url"] == "https://chatgpt.com/c/first"
    with pytest.raises(ValueError):
        journal.retry_unsent(row["name"])
    journal.attach(row["name"], stored["chat_url"])
    assert journal.rows()[0]["state"] == "RUNNING"


@pytest.mark.parametrize("label,expected", [
    ("Open Scarica batch_BENEVENTO_2.csv", True),
    ("Scarica batch_BENEVENTO_2.csv", True),
    ("Download batch_BENEVENTO_2.csv", True),
    ("batch_BENEVENTO_2.csv", True),
    ("Open Scarica batch_BENEVENTO_20.csv", False),
    ("Open Scarica batch_BENEVENTO_2.csv.zip", False),
    ("batch_BENEVENTO_2.csv.bak", False),
])
def test_csv_accessible_name(label, expected):
    from core.integration.automation.browser import csv_link_name
    assert bool(csv_link_name("batch_BENEVENTO_2.csv").fullmatch(label)) is expected


def test_watch_rendered_csv_without_author_role(monkeypatch):
    from core.integration.automation import browser
    from types import SimpleNamespace

    class Link:
        async def is_visible(self):
            return True

    link = Link()

    class Page:
        url = "https://chatgpt.com/c/first"

        def get_by_role(self, role, name):
            async def all_matches():
                return [link] if role == "link" and name.fullmatch(
                    "Open Scarica batch_BENEVENTO_2.csv") else []
            return SimpleNamespace(all=all_matches)

    async def no_challenge(page):
        pass

    async def not_generating(page):
        return False

    monkeypatch.setattr(browser, "check_service", no_challenge)
    monkeypatch.setattr(browser, "generation_visible", not_generating)
    row = {"name": "batch_BENEVENTO_2",
           "chat_url": Page.url, "csv_path": "batch_BENEVENTO_2.csv"}
    assert asyncio.run(browser.check(Page(), row)) == "READY"


def test_watch_only_never_dispatches(journal):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 0)

    class Backend:
        async def dispatch(self, *args, **kwargs):
            pytest.fail("watch-only dispatched a batch")

        async def check(self, page, row):
            return "READY"

    with progress_operation("watch-only") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object()], project="synthetic",
            downloads=None, delay=0, interval=0.01, max_wait=60, max_inflight=1,
            download_enabled=False, progress=progress,
            backend=Backend(), dispatch_limit=0), timeout=8))
    assert journal.summary()["counts"] == {"READY": 1, "PENDING": 1}


@pytest.mark.parametrize("count,enabled", [(0, True), (1, True), (2, True), (1, False)])
def test_direct_download_button_requires_unique_enabled_control(count, enabled):
    from core.integration.automation import browser
    from types import SimpleNamespace

    class Button:
        async def is_visible(self):
            return True

        async def is_enabled(self):
            return enabled

    buttons = [Button() for _ in range(count)]

    class Page:
        def get_by_role(self, role, name):
            assert role == "button"
            assert name.fullmatch("Scarica file")
            assert name.fullmatch("Scarica")
            assert name.fullmatch("Download")
            assert not name.fullmatch("Scarica tutto")

            async def all_matches():
                return buttons

            return SimpleNamespace(all=all_matches)

    result = asyncio.run(browser.find_download_button(Page()))
    assert result is (buttons[0] if count == 1 and enabled else None)


def test_ready_batch_rechecked_only_in_download_mode(journal, tmp_path):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 0)
    journal.mark(row["batch_id"], "READY")

    class Backend:
        checks = 0

        async def dispatch(self, *args, **kwargs):
            pytest.fail("watch-only dispatched a batch")

        async def check(self, page, row):
            self.checks += 1
            if self.checks > 1:
                Path(row["csv_path"]).write_text("page_ref,revision,target\n")
                return "COLLECTED"
            return "READY"

        @asynccontextmanager
        async def download_tab(self, anchor, row, source):
            yield False  # next attempt requires a fresh watcher check

    backend = Backend()
    for enabled in (False, True):
        with progress_operation("ready recovery") as progress:
            asyncio.run(asyncio.wait_for(operate(journal, [object()], project="synthetic",
                downloads=tmp_path, delay=0, interval=0.01, max_wait=60, max_inflight=1,
                download_enabled=enabled, progress=progress,
                backend=backend, dispatch_limit=0), timeout=8))
    assert backend.checks == 2
    assert journal.summary()["counts"] == {"COLLECTED": 1, "PENDING": 1}


def test_local_download_waits_for_complete_exact_file(journal, tmp_path):
    from core.integration.automation.downloads import wait_for_local_csv

    row = journal.rows()[0]
    directory = tmp_path / "downloads"
    directory.mkdir()
    source = directory / Path(row["csv_path"]).name
    partial = source.with_name(source.name + ".crdownload")
    partial.write_text("page_ref,revision,target\n")
    # A numbered duplicate must not be used.
    (directory / "batch_1 (1).csv").write_text("page_ref,revision,target\n")

    async def scenario():
        task = asyncio.create_task(wait_for_local_csv(
            directory, row["csv_path"], row["zip_path"], timeout=2, interval=0.01))
        await asyncio.sleep(0.03)
        assert not task.done()
        partial.write_text("page_ref,revision,target\nbatch_1,r1,event:x\n")
        partial.rename(source)
        assert await task == 1

    asyncio.run(scenario())
    assert Path(row["csv_path"]).read_bytes() == source.read_bytes()


def test_local_download_timeout_does_not_accept_other_file(journal, tmp_path):
    from core.integration.automation.downloads import wait_for_local_csv

    row = journal.rows()[0]
    (tmp_path / "batch_1 (1).csv").write_text("page_ref,revision,target\n")
    with pytest.raises(TimeoutError):
        asyncio.run(wait_for_local_csv(tmp_path, row["csv_path"], row["zip_path"],
                                       timeout=0.03, interval=0.01))
    assert not Path(row["csv_path"]).exists()


def test_local_download_invalid_csv_is_not_published(journal, tmp_path):
    from core.integration.automation.downloads import wait_for_local_csv

    row = journal.rows()[0]
    (tmp_path / "batch_1.csv").write_text("wrong,header\n")
    with pytest.raises(ValueError):
        asyncio.run(wait_for_local_csv(tmp_path, row["csv_path"], row["zip_path"],
                                       timeout=1, interval=0.01))
    assert not Path(row["csv_path"]).exists()


@pytest.mark.parametrize("scenario,expected", [
    ("existing", []), ("partial", ["open"]), ("direct", ["open"]),
    ("viewer", ["open", "download"]), ("preview", ["open", "download"]),
    ("already_open", ["download"]), ("missing", ["open"]), ("delayed", ["open"]),
])
def test_download_in_named_viewer(monkeypatch, tmp_path, scenario, expected):
    from unittest.mock import AsyncMock, Mock
    from core.integration.automation import browser

    source = tmp_path / "batch_BENEVENTO_11.csv"
    if scenario == "existing":
        source.touch()
    row = {"name": source.stem, "chat_url": "https://chatgpt.com/c/first"}
    actions = []
    page = Mock(url=row["chat_url"], bring_to_front=AsyncMock())
    panel = page.get_by_role.return_value
    panel.is_visible = AsyncMock(side_effect=lambda: scenario == "already_open" or
        (bool(actions) and scenario in ("viewer", "preview", "missing")))

    async def open_file(**kwargs):
        actions.append("open")
        if scenario == "partial":
            source.with_suffix(".csv.crdownload").touch()
        elif scenario == "direct":
            source.touch()

    opener = Mock(click=AsyncMock(side_effect=open_file), is_enabled=AsyncMock(return_value=True))
    download = Mock(click=AsyncMock(side_effect=lambda **kw: actions.append("download")))
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "find_csv_link",
                        AsyncMock(return_value=None if scenario == "preview" else opener))
    monkeypatch.setattr(browser, "find_csv_preview", AsyncMock(return_value=opener))
    find = AsyncMock(return_value=None if scenario == "missing" else download)
    monkeypatch.setattr(browser, "find_download_button", find)
    result = asyncio.run(browser.click_download_control(page, row, source, viewer_timeout=0))
    assert result == (scenario != "missing")
    assert actions == expected
    if scenario != "existing":
        page.get_by_role.assert_called_once_with("tabpanel", name=source.name, exact=True)
    if "download" in expected or scenario == "missing":
        find.assert_awaited_once_with(panel)
    else:
        find.assert_not_awaited()


def test_foreground_interactions_are_serialized():
    from core.integration.automation import chrome_connection
    from types import SimpleNamespace

    events = []

    async def interact(name):
        async def bring_to_front():
            events.append(("focus", name))

        page = SimpleNamespace(bring_to_front=bring_to_front)
        async with chrome_connection.foreground(page, name, "test"):
            events.append(("start", name))
            await asyncio.sleep(0)
            events.append(("end", name))

    async def scenario():
        token = chrome_connection._focus_lock.set(asyncio.Lock())
        try:
            await asyncio.gather(interact("a"), interact("b"))
        finally:
            chrome_connection._focus_lock.reset(token)

    asyncio.run(scenario())
    assert events == [("focus", "a"), ("start", "a"), ("end", "a"),
                      ("focus", "b"), ("start", "b"), ("end", "b")]


def test_click_timeout_diagnostics_do_not_log_raw_dom(caplog):
    from core.integration.automation.chrome_connection import normal_click

    class Control:
        async def click(self, **kwargs):
            raise TimeoutError("private document text intercepts pointer events")

    with pytest.raises(TimeoutError):
        asyncio.run(normal_click(Control(), "batch_1", "download", timeout=100))
    assert "elemento sovrapposto" in caplog.text
    assert "private document text" not in caplog.text


def test_hover_timeout_prevents_click(caplog):
    from core.integration.automation.chrome_connection import normal_click

    class Control:
        async def hover(self, **kwargs):
            raise TimeoutError("not visible")

        async def click(self, **kwargs):
            pytest.fail("click after failed hover")

    with pytest.raises(TimeoutError):
        asyncio.run(normal_click(Control(), "batch_1", "download", timeout=100, hover=True))
    assert "fase=hover" in caplog.text


def test_preview_matches_exact_csv_name():
    from core.integration.automation.browser import find_csv_preview
    from types import SimpleNamespace

    class Button:
        async def is_visible(self):
            return True

    expected = Button()
    other = Button()

    class Page:
        def get_by_role(self, role, name):
            assert role == "button"
            async def all_matches():
                return [button for label, button in [
                    ("Apri l'anteprima di batch_BENEVENTO_10.csv", expected),
                    ("Apri l'anteprima di batch_BENEVENTO_100.csv", other),
                ] if name.fullmatch(label)]
            return SimpleNamespace(all=all_matches)

    assert asyncio.run(find_csv_preview(Page(), "batch_BENEVENTO_10.csv")) is expected


def test_monitor_only_checks_all_existing_chats(journal):
    failed, unrelated = journal.rows()
    journal.submitted(failed["batch_id"], "https://chatgpt.com/c/failed", 0)
    journal.mark(failed["batch_id"], "UNCERTAIN", error="check:TimeoutError")
    journal.submitted(unrelated["batch_id"], "https://chatgpt.com/c/unrelated", 0)

    class Backend:
        checked = []

        async def dispatch(self, *args, **kwargs):
            pytest.fail("retry mode must never submit")

        async def check(self, page, row):
            self.checked.append(row["name"])
            Path(row["csv_path"]).write_text("page_ref,revision,target\n")
            return "COLLECTED"

    backend = Backend()
    with progress_operation("retry downloads") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object()], project="synthetic",
            downloads=None, delay=0, interval=0.01, max_wait=60, max_inflight=1,
            download_enabled=True, progress=progress,
            backend=backend, dispatch_limit=0), timeout=8))
    assert backend.checked == [failed["name"], unrelated["name"]]
    assert journal.summary()["counts"] == {"COLLECTED": 2}
    assert journal.rows()[0]["chat_url"] == "https://chatgpt.com/c/failed"


def test_monitor_recovers_known_url_but_not_unknown_dispatch(journal):
    first, second = journal.rows()
    journal.mark(first["batch_id"], "UNCERTAIN", error="check:TimeoutError")
    journal.submitted(second["batch_id"], "https://chatgpt.com/c/second", 0)
    journal.mark(second["batch_id"], "UNCERTAIN", error="interrupted_dispatch")
    claimed = journal.claim(dispatch=False, download_enabled=True)
    assert claimed[1]["batch_id"] == second["batch_id"]
    assert journal.claim(dispatch=False, download_enabled=True) is None
    assert journal.summary()["counts"] == {"UNCERTAIN": 1, "CHECKING": 1}


def test_keyboard_activation_refuses_disabled_control():
    from core.integration.automation.chrome_connection import normal_click

    class Control:
        async def is_visible(self):
            return True

        async def is_enabled(self):
            return False

        async def press(self, *args, **kwargs):
            pytest.fail("disabled control must not be activated")

    with pytest.raises(RuntimeError):
        asyncio.run(normal_click(Control(), "batch_1", "download", timeout=100, key="Enter"))

def test_download_manager_slow_transfer_does_not_block_watcher(journal, tmp_path, monkeypatch, caplog):
    from core.integration.automation import download_manager
    import logging

    caplog.set_level(logging.INFO)
    for row in journal.rows():
        journal.submitted(row["batch_id"], "https://chatgpt.com/c/" + row["name"], 0)
    first_started = asyncio.Event()
    second_done = asyncio.Event()
    checked = []
    anchor = object()

    class Backend:
        async def check(self, page, row):
            assert page is anchor
            if checked:
                await first_started.wait()
            checked.append(row["name"])
            return "READY"

        @asynccontextmanager
        async def download_tab(self, page, row, source):
            assert page is anchor
            yield True

    async def transfer(directory, destination, archive):
        if Path(destination).stem == "batch_1" and not first_started.is_set():
            first_started.set()
            await second_done.wait()
            raise TimeoutError
        Path(destination).write_text("page_ref,revision,target\n")
        if Path(destination).stem == "batch_2":
            await asyncio.sleep(0.05)
            assert journal.summary()["counts"] == {"DOWNLOADING": 2}
            second_done.set()
        return 0

    monkeypatch.setattr(download_manager, "wait_for_local_csv", transfer)
    with progress_operation("download pilot", interval=0.01) as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [anchor], project="synthetic",
            downloads=tmp_path, delay=0, interval=0.01, max_wait=60, max_inflight=1,
            download_enabled=True, progress=progress,
            backend=Backend(), dispatch_limit=0), timeout=6))
    assert checked == ["batch_1", "batch_2", "batch_1"]
    assert journal.summary()["counts"] == {"COLLECTED": 2}
    assert journal.rows()[0]["error"] is None
    assert "heartbeat" in caplog.text and "attesa file stabile" in caplog.text
    assert "stato=success | acquisiti=2 | falliti=1" in caplog.text


def test_interrupted_download_recovery_and_reservations(journal, tmp_path):
    first, second = journal.rows()
    journal.submitted(first["batch_id"], "https://chatgpt.com/c/one", 0)
    journal.mark(first["batch_id"], "DOWNLOAD_QUEUED")
    assert journal.claim(max_inflight=1)[1]["batch_id"] == second["batch_id"]
    journal.submitted(second["batch_id"], "https://chatgpt.com/c/two", 0)
    journal.mark(second["batch_id"], "DOWNLOADING")
    (tmp_path / "batch_2.csv").write_text("page_ref,revision,target\n")
    reconcile(journal, tmp_path)
    assert not Path(second["csv_path"]).exists()
    journal.recover()
    assert journal.summary()["counts"] == {"READY": 1, "UNCERTAIN": 1}
    assert journal.rows()[1]["error"] == "download:interrupted"
    first_check = journal.claim(dispatch=False, download_enabled=True)
    second_check = journal.claim(dispatch=False, download_enabled=True)
    assert {first_check[1]["batch_id"], second_check[1]["batch_id"]} == {
        first["batch_id"], second["batch_id"]}
    assert journal.claim(dispatch=False, download_enabled=True) is None


def test_download_tab_isolated_and_closed(monkeypatch, tmp_path):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    tab = Mock(close=AsyncMock())
    anchor = Mock()
    anchor.context.new_page = AsyncMock(return_value=tab)
    monkeypatch.setattr(browser, "check", AsyncMock(return_value="READY"))
    click = AsyncMock(return_value=True)
    monkeypatch.setattr(browser, "click_download_control", click)
    row = {"name": "batch_1"}
    source = tmp_path / "batch_1.csv"

    async def scenario():
        async with browser.download_tab(anchor, row, source) as started:
            assert started
            tab.close.assert_not_awaited()
        tab.close.assert_awaited_once()
        source.touch()
        async with browser.download_tab(anchor, row, source) as started:
            assert started
        anchor.context.new_page.assert_awaited_once()
        click.assert_awaited_once_with(tab, row, source)

    asyncio.run(scenario())


def test_download_drains_before_exit_and_releases_generation_slot(journal, tmp_path):
    second_sent = asyncio.Event()

    class Backend:
        async def dispatch(self, page, project, row, *, on_url):
            if row["name"] == "batch_2":
                assert journal.rows()[0]["state"] in ("DOWNLOAD_QUEUED", "DOWNLOADING")
                second_sent.set()
            return "https://chatgpt.com/c/" + row["name"]

        async def check(self, page, row):
            return "READY"

        @asynccontextmanager
        async def download_tab(self, anchor, row, source):
            if row["name"] == "batch_1":
                await second_sent.wait()
            source.write_text("page_ref,revision,target\n")
            yield True
            assert Path(row["csv_path"]).is_file()

    with progress_operation("download drain") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object(), object()], project="synthetic",
            downloads=tmp_path, delay=0, interval=0.01, max_wait=60, max_inflight=1,
            download_enabled=True, progress=progress,
            backend=Backend()), timeout=15))
    assert journal.summary()["counts"] == {"COLLECTED": 2}
    assert [r["attempts"] for r in journal.rows()] == [1, 1]


def test_download_challenge_stops_dispatch(journal, tmp_path):
    from core.integration.automation.browser import ServicePaused

    journal.submitted("batch_1", "https://chatgpt.com/c/one", 0)

    class Backend:
        async def check(self, page, row):
            return "READY"

        @asynccontextmanager
        async def download_tab(self, anchor, row, source):
            raise ServicePaused("verification")
            yield

    with progress_operation("download pause") as progress:
        assert asyncio.run(asyncio.wait_for(operate(journal, [object()], project="synthetic",
            downloads=tmp_path, delay=0, interval=0.01, max_wait=60, max_inflight=1,
            download_enabled=True, progress=progress,
            backend=Backend(), dispatch_limit=0), timeout=5))
    assert journal.summary()["counts"] == {"UNCERTAIN": 1, "PENDING": 1}
    assert journal.rows()[0]["error"] == "download:interrupted"


def test_fresh_chat_waits_for_unique_csv_without_reloading(monkeypatch):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15", csv_path="batch_15.csv", chat_url="https://chatgpt.com/c/test")
    page = Mock(url="about:blank")

    async def navigate(url, **kwargs):
        page.url = url

    page.goto = AsyncMock(side_effect=navigate)
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "generation_visible", AsyncMock(return_value=False))
    monkeypatch.setattr(browser, "find_csv_preview", AsyncMock(return_value=None))
    lookup = AsyncMock(side_effect=[None, browser.AmbiguousCsvControl(), object()])
    monkeypatch.setattr(browser, "find_csv_link", lookup)
    assert asyncio.run(browser.check(page, row)) == "READY"
    page.goto.assert_awaited_once()
    assert lookup.await_count == 3


def test_viewer_waits_for_late_button(monkeypatch, tmp_path):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    page = Mock(url="https://chatgpt.com/c/test", bring_to_front=AsyncMock())
    page.get_by_role.return_value.is_visible = AsyncMock(return_value=True)
    button = Mock(click=AsyncMock())
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "find_download_button", AsyncMock(side_effect=[None, button]))
    row = dict(name="batch_15", chat_url=page.url)
    assert asyncio.run(browser.click_download_control(page, row, tmp_path / "batch_15.csv"))
    button.click.assert_awaited_once()


def test_unlimited_sender_does_not_wait_for_any_review(journal):
    all_sent = asyncio.Event()
    sender, watcher = object(), object()

    class Backend:
        sent = []

        async def dispatch(self, page, project, row, *, on_url):
            assert page is sender
            self.sent.append(row["name"])
            if len(self.sent) == 2:
                all_sent.set()
            return "https://chatgpt.com/c/" + row["name"]

        async def check(self, page, row):
            await all_sent.wait()
            assert len(self.sent) == 2
            Path(row["csv_path"]).write_text("page_ref,revision,target\n")
            return "COLLECTED"

    backend = Backend()
    with progress_operation("unlimited dispatch") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [sender, watcher],
            project="synthetic", downloads=None, delay=0, interval=0.01,
            max_wait=60, max_inflight=0, download_enabled=False,
            progress=progress, backend=backend), timeout=5))
    assert backend.sent == ["batch_1", "batch_2"]
    assert journal.summary()["counts"] == {"COLLECTED": 2}
    assert [r["attempts"] for r in journal.rows()] == [1, 1]


def test_watcher_retries_errors_and_old_running_chat(journal):
    import time

    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 0)
    with journal.db:
        journal.db.execute("UPDATE batches SET submitted_at=? WHERE batch_id=?",
                           (time.time() - 100, row["batch_id"]))

    class Backend:
        calls = 0

        async def dispatch(self, *args, **kwargs):
            pytest.fail("A known URL must never be resubmitted")

        async def check(self, page, row):
            self.calls += 1
            if self.calls == 1:
                raise TimeoutError
            if self.calls == 2:
                assert row["retry_count"] == 1
                return "RUNNING"
            assert row["retry_count"] == 2
            Path(row["csv_path"]).write_text("page_ref,revision,target\n")
            return "COLLECTED"

    backend = Backend()
    with progress_operation("automatic retries") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object()],
            project="synthetic", downloads=None, delay=0, interval=0.01,
            max_wait=1, max_inflight=0, download_enabled=False,
            progress=progress, backend=backend, dispatch_limit=0), timeout=5))
    assert backend.calls == 3
    assert journal.rows()[0]["state"] == "COLLECTED"
    assert journal.rows()[0]["attempts"] == 1
    assert journal.rows()[0]["retry_count"] == 0


def test_local_conflict_is_preserved_and_watch_resumes_after_removal(journal, tmp_path):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 0)
    source = tmp_path / "batch_1.csv"
    source.write_text("invalid\n")
    reconcile(journal, tmp_path)
    assert source.read_text() == "invalid\n"
    assert journal.claim(dispatch=False, download_enabled=True) is None
    source.unlink()
    reconcile(journal, tmp_path)
    assert journal.claim(dispatch=False, download_enabled=True)[1]["batch_id"] == row["batch_id"]


def test_read_only_status_does_not_recover_active_dispatch(journal):
    row = journal.claim()[1]
    snapshot = Queue.read_summary(journal.path)
    assert snapshot["counts"] == {"DISPATCHING": 1, "PENDING": 1}
    assert journal.rows()[0]["batch_id"] == row["batch_id"]
    assert journal.rows()[0]["state"] == "DISPATCHING"


def test_backoff_is_persisted_and_excludes_not_due_chat(journal):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/first", 0)
    assert journal.schedule_retry(row["batch_id"], error="check:TimeoutError", interval=60) == 60
    assert journal.schedule_retry(row["batch_id"], error="check:TimeoutError", interval=60) == 120
    stored = journal.rows()[0]
    assert stored["retry_count"] == 2
    assert journal.claim(dispatch=False, now=stored["next_check_at"] - 1) is None
    assert journal.claim(dispatch=False, now=stored["next_check_at"])[1]["batch_id"] == row["batch_id"]


def test_service_pause_stops_dispatchers_and_watchers(journal):
    from core.integration.automation.browser import ServicePaused

    class Backend:
        calls = []

        async def dispatch(self, page, project, row, *, on_url):
            self.calls.append(row["name"])
            raise ServicePaused("verification")

        async def check(self, page, row):
            pytest.fail("No checks through a service challenge")

    backend = Backend()
    with progress_operation("service pause") as progress:
        assert asyncio.run(asyncio.wait_for(operate(journal, [object(), object()],
            project="synthetic", downloads=None, delay=0, interval=0.01,
            max_wait=60, max_inflight=0, download_enabled=False,
            progress=progress, backend=backend), timeout=5))
    assert backend.calls == ["batch_1"]
    assert journal.summary()["counts"] == {"UNCERTAIN": 1, "PENDING": 1}


def test_existing_queue_schema_migrates_without_losing_state(journal):
    row = journal.claim()[1]
    journal.submitted(row["batch_id"], "https://chatgpt.com/c/existing", 0)
    with journal.db:
        journal.db.execute("ALTER TABLE batches DROP COLUMN retry_count")
    other = Queue(journal.path)
    try:
        stored = other.rows()[0]
        assert stored["chat_url"] == "https://chatgpt.com/c/existing"
        assert stored["state"] == "RUNNING"
        assert stored["retry_count"] == 0
    finally:
        other.close()


def test_background_interactions_do_not_force_focus_or_serialize():
    from core.integration.automation import chrome_connection
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        first = SimpleNamespace(bring_to_front=AsyncMock())
        second = SimpleNamespace(bring_to_front=AsyncMock())

        async def interact_first():
            async with chrome_connection.foreground(first, "a", "test"):
                entered.set()
                await release.wait()

        async def interact_second():
            await entered.wait()
            async with chrome_connection.foreground(second, "b", "test"):
                release.set()

        token = chrome_connection._focus_lock.set(None)
        try:
            await asyncio.wait_for(asyncio.gather(interact_first(), interact_second()), timeout=2)
            first.bring_to_front.assert_not_awaited()
            second.bring_to_front.assert_not_awaited()
        finally:
            chrome_connection._focus_lock.reset(token)

    asyncio.run(scenario())


@pytest.mark.parametrize("enabled", [False, True])
def test_connected_tabs_propagate_focus_mode(enabled):
    from core.integration.automation import chrome_connection
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    page = SimpleNamespace(url="about:blank", is_closed=Mock(return_value=False),
                           close=AsyncMock(), bring_to_front=AsyncMock())
    context = SimpleNamespace(new_page=AsyncMock(return_value=page))
    browser = SimpleNamespace(contexts=[context], close=AsyncMock())
    driver = SimpleNamespace(chromium=SimpleNamespace(
        connect_over_cdp=AsyncMock(return_value=browser)))

    async def scenario():
        original = chrome_connection._focus_lock.get()
        async with chrome_connection.connected_tabs(
                driver, "http://127.0.0.1:9222", 1, foreground_enabled=enabled):
            assert (chrome_connection._focus_lock.get() is not None) is enabled
            async with chrome_connection.foreground(page, "batch", "test"):
                pass
        assert chrome_connection._focus_lock.get() is original

    asyncio.run(scenario())
    assert page.bring_to_front.await_count == int(enabled)


@pytest.mark.parametrize("actual, matches", [
    ("https://chatgpt.com/c/abc-123", True),
    ("https://chatgpt.com/c/abc-123/?model=test#viewer", True),
    ("https://chatgpt.com/g/g-p-example/c/abc-123?x=1", True),
    ("https://chatgpt.com/c/abc-1234", False),
    ("https://chatgpt.com/g/g-p-example/project", False),
    ("https://other.example/c/abc-123", False),
    ("https://chatgpt.com.evil.example/c/abc-123", False),
    ("http://chatgpt.com/c/abc-123", False),
])
def test_conversation_identity_across_routes(actual, matches):
    from core.integration.automation import browser
    assert browser.same_conversation(
        "https://chatgpt.com/g/g-p-example/c/abc-123", actual) is matches


def test_project_chat_redirect_preserves_identity_without_second_navigation(monkeypatch):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15", csv_path="batch_15.csv",
               chat_url="https://chatgpt.com/g/g-p-example/c/abc-123")
    page = Mock(url="https://chatgpt.com/g/g-p-example/project")

    async def navigate(url, **kwargs):
        page.url = "https://chatgpt.com/c/abc-123?model=test"

    page.goto = AsyncMock(side_effect=navigate)
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "generation_visible", AsyncMock(return_value=False))
    monkeypatch.setattr(browser, "find_csv_link", AsyncMock(return_value=object()))
    assert asyncio.run(browser.check(page, row)) == "READY"
    page.goto.assert_awaited_once()
    page.goto.reset_mock()
    assert asyncio.run(browser.check(page, row)) == "READY"
    page.goto.assert_not_awaited()


def test_waits_for_temporary_project_redirect_without_reading_wrong_chat(monkeypatch):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15", csv_path="batch_15.csv",
               chat_url="https://chatgpt.com/g/g-p-example/c/abc-123")
    page = Mock(url="https://chatgpt.com/c/other")

    async def navigate(url, **kwargs):
        page.url = "https://chatgpt.com/g/g-p-example/project"

    async def settle(seconds):
        page.url = "https://chatgpt.com/c/abc-123"

    async def lookup(*args):
        assert browser.same_conversation(row["chat_url"], page.url)
        return object()

    page.goto = AsyncMock(side_effect=navigate)
    monkeypatch.setattr(browser.asyncio, "sleep", settle)
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "generation_visible", AsyncMock(return_value=False))
    monkeypatch.setattr(browser, "find_csv_link", AsyncMock(side_effect=lookup))
    assert asyncio.run(browser.check(page, row)) == "READY"
    page.goto.assert_awaited_once()


def test_wrong_conversation_is_not_inspected(monkeypatch, caplog):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15", csv_path="batch_15.csv",
               chat_url="https://chatgpt.com/c/private-expected")
    page = Mock(url="https://chatgpt.com/c/private-other", goto=AsyncMock())
    monkeypatch.setattr(browser, "CHAT_HYDRATION_SECONDS", 0)
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    lookup = AsyncMock()
    monkeypatch.setattr(browser, "find_csv_link", lookup)
    with pytest.raises(browser.ConversationChanged):
        asyncio.run(browser.check(page, row))
    lookup.assert_not_awaited()
    assert "id_osservato=diverso" in caplog.text
    assert "private-expected" not in caplog.text
    assert "private-other" not in caplog.text


def test_route_changes_during_dom_read_are_rejected(monkeypatch):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15", csv_path="batch_15.csv",
               chat_url="https://chatgpt.com/c/expected")
    page = Mock(url=row["chat_url"])

    async def generation_changed(*args):
        page.url = "https://chatgpt.com/c/other"
        return False

    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "generation_visible", generation_changed)
    monkeypatch.setattr(browser, "find_csv_link", AsyncMock(return_value=object()))
    with pytest.raises(browser.ConversationChanged):
        asyncio.run(browser.check(page, row))


def test_download_accepts_canonical_identity_and_rejects_different_chat(monkeypatch, tmp_path):
    from core.integration.automation import browser
    from unittest.mock import AsyncMock, Mock

    row = dict(name="batch_15",
               chat_url="https://chatgpt.com/g/g-p-example/c/abc-123")
    page = Mock(url="https://chatgpt.com/c/abc-123?viewer=1")
    page.get_by_role.return_value.is_visible = AsyncMock(return_value=True)
    button = Mock(click=AsyncMock())
    monkeypatch.setattr(browser, "check_service", AsyncMock())
    monkeypatch.setattr(browser, "find_download_button", AsyncMock(return_value=button))
    source = tmp_path / "batch_15.csv"
    assert asyncio.run(browser.click_download_control(page, row, source))
    button.click.assert_awaited_once()
    page.url = "https://chatgpt.com/c/other"
    with pytest.raises(browser.ConversationChanged):
        asyncio.run(browser.click_download_control(page, row, source))
    button.click.assert_awaited_once()


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf")])
def test_invalid_pacing_delay(value):
    from core.integration.automation.pacing import validate_delay
    with pytest.raises(ValueError):
        validate_delay(value)


def test_navigation_pacing_shared_across_tabs_and_restored():
    from core.integration.automation import browser
    from core.integration.automation.pacing import navigation_pacing, _navigation_pacer
    from types import SimpleNamespace

    starts = []

    async def goto(url, **kwargs):
        starts.append(asyncio.get_running_loop().time())
        return SimpleNamespace(status=200)

    async def scenario():
        pages = [SimpleNamespace(goto=goto) for _ in range(3)]
        assert _navigation_pacer.get() is None
        with navigation_pacing(0.025):
            await asyncio.gather(*(browser.navigate(page, "https://chatgpt.com/")
                                   for page in pages))
        assert _navigation_pacer.get() is None

    asyncio.run(scenario())
    assert len(starts) == 3
    assert all(b - a >= 0.024 for a, b in zip(starts, starts[1:]))


@pytest.mark.parametrize("status", [403, 429])
def test_navigation_refusal_pauses_without_retry(status):
    from core.integration.automation import browser
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    page = SimpleNamespace(goto=AsyncMock(return_value=SimpleNamespace(status=status)))
    with pytest.raises(browser.ServicePaused, match=str(status)):
        asyncio.run(browser.navigate(page, "https://chatgpt.com/"))
    page.goto.assert_awaited_once()


def test_worker_pacing_between_jobs(journal, tmp_path, monkeypatch):
    from core.integration.automation import orchestrator, download_manager
    dispatch_times = []
    watch_times = []
    download_times = []
    pauses = []

    async def record_pause(seconds):
        pauses.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(orchestrator, "cooldown", record_pause)
    monkeypatch.setattr(download_manager, "cooldown", record_pause)

    class Backend:
        async def dispatch(self, page, project, row, *, on_url):
            dispatch_times.append(row["name"])
            return "https://chatgpt.com/c/" + row["name"]

        async def check(self, page, row):
            watch_times.append(row["name"])
            return "READY"

        @asynccontextmanager
        async def download_tab(self, page, row, source):
            download_times.append(row["name"])
            yield True

    async def publish(directory, destination, archive):
        Path(destination).write_text("page_ref,revision,target\n")
        return 0

    monkeypatch.setattr(download_manager, "wait_for_local_csv", publish)
    with progress_operation("pacing") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object(), object()],
            project="synthetic", downloads=tmp_path, delay=0, interval=0.01,
            max_wait=60, max_inflight=0, download_enabled=True,
            progress=progress, backend=Backend(), download_workers=1,
            dispatch_delay=15, watch_delay=5, download_delay=7), timeout=5))
    assert len(dispatch_times) == len(watch_times) == len(download_times) == 2
    assert 15 in pauses and 5 in pauses and 7 in pauses
    assert journal.summary()["counts"] == {"COLLECTED": 2}
