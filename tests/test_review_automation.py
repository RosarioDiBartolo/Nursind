"""Offline queue, identity, scheduling and non-overwriting publication regressions."""
import asyncio
import json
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


@pytest.mark.parametrize("reuse", [False, True])
@pytest.mark.parametrize("dispatch_limit", [None, 1])
def test_two_workers_dispatch_and_collect(journal, reuse, dispatch_limit):
    class Backend:
        sent = []
        checks = {}

        async def dispatch(self, page, project, row):
            self.sent.append(row["name"])
            await asyncio.sleep(0)
            return "https://chatgpt.com/c/" + row["name"]

        async def check(self, page, row, *, download_enabled):
            name = row["name"]
            self.checks[name] = self.checks.get(name, 0) + 1
            if self.checks[name] == 1:
                return "RUNNING"
            Path(row["csv_path"]).write_text("page_ref,revision,target\n")
            return "COLLECTED"

    backend = Backend()
    with progress_operation("synthetic orchestration") as progress:
        asyncio.run(asyncio.wait_for(operate(journal, [object(), object()],
            project="synthetic", downloads=None, delay=0, interval=0.01,
            max_wait=60, max_inflight=2, reuse_tabs=reuse, download_enabled=True,
            progress=progress, backend=backend, dispatch_limit=dispatch_limit), timeout=8))
    if dispatch_limit == 1:
        assert backend.sent == ["batch_1"]
        assert journal.summary()["counts"] == {"COLLECTED": 1, "PENDING": 1}
        assert journal.rows()[1]["attempts"] == 0
    else:
        assert sorted(backend.sent) == ["batch_1", "batch_2"]
        assert journal.summary()["counts"] == {"COLLECTED": 2}
