"""Distributed review packaging and real workspace-ingest regression tests."""
import csv
import json
from pathlib import Path
from zipfile import ZipFile

import pytest
from core.integration import distributed

from core.integration.distributed import collect, split, status, _chunks
from core.integration.review import SCHEMA
from core.integration.service import snapshot
from core.integration.validation import FIELDS
from test_integration_cli import publish, proposal


def workspace(run):
    folder = run / "reviews" / "source"
    folder.mkdir(parents=True)
    (folder / "AGENTS.md").write_text("Compila integration.csv.", encoding="utf-8")
    manifest = dict(schema=SCHEMA, run=str(run), lots=[], pages=[], errors=[])
    rows = {}
    for lot in ("LATINA", "VERONA"):
        artifacts = run / lot / "artifacts"
        publish(artifacts)
        view, = snapshot(artifacts)["pages"]
        rows[lot] = proposal(view, "event")
        csv_name = f"{lot}/integration.csv"
        pdf = f"{lot}/pages/p.pdf"
        context = f"{lot}/context/p.json"
        manifest["lots"].append(dict(lot=lot, artifacts=str(artifacts), csv=csv_name))
        manifest["pages"].append(dict(lot=lot, page_ref=view["page"]["page_ref"],
                                      revision=view["revision"], csv=csv_name, pdf=pdf,
                                      context=context, original_page=1, status="PARTIAL"))
        for rel, data in ((pdf, b"fixture PDF bytes"), (context, json.dumps(view).encode()),
                          (csv_name, b"existing agent proposals must not be copied")):
            path = folder / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
    (folder / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return folder, rows


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, [*FIELDS, "depends_on"])
        writer.writeheader()
        writer.writerows(rows)


def test_batches_scoped_and_repeatable(tmp_path):
    source, _ = workspace(tmp_path)
    result = split(tmp_path, source, max_pages=1)
    assert result["added"] == 2 and result["pages"] == 2
    assert split(tmp_path, source)["added"] == 0
    assert status(tmp_path)["counts"]["PENDING"] == 2
    for batch in result["batches"]:
        with ZipFile(batch["zip"]) as z:
            manifest = json.loads(z.read("manifest.json"))
            entry, = manifest["lots"]
            page, = manifest["pages"]
            assert entry["lot"] == page["lot"] == batch["lot"]
            assert page["csv"] == entry["csv"] == batch["csv"]
            assert page["pdf"] in z.namelist() and page["context"] in z.namelist()
            assert len(z.read(batch["csv"]).splitlines()) == 1
            assert batch["csv"] in z.read("AGENTS.md").decode()
    assert (source / "LATINA/integration.csv").read_bytes() == b"existing agent proposals must not be copied"


def test_collect_incremental_authorized_and_idempotent(tmp_path):
    source, rows = workspace(tmp_path)
    result = split(tmp_path, source)
    batches = {b["lot"]: b for b in result["batches"]}
    inbox = tmp_path / "submissions"
    first = inbox / batches["LATINA"]["csv"]
    write_csv(first, [rows["LATINA"], {**rows["LATINA"], "revision": "not-authorized"}])
    preview = collect(tmp_path, inbox=inbox, ingest=False)
    assert preview["accepted"] == 1 and preview["rejected"] == 1
    assert not (tmp_path / "LATINA/artifacts/integration/history.json").exists()
    actual = collect(tmp_path, inbox=inbox)
    assert actual["persisted"] == 1 and actual["rejected"] == 1 and not actual["errors"]
    report = json.loads((Path(actual["results"][0]["report_dir"]) / "report.json").read_text())
    assert report["counts"]["PAGE_NOT_AUTHORIZED"] == 1
    assert collect(tmp_path, inbox=inbox)["skipped"] == 1
    assert status(tmp_path)["counts"]["PARTIAL"] == 1
    write_csv(inbox / batches["VERONA"]["csv"], [rows["VERONA"]])
    actual = collect(tmp_path, inbox=inbox)
    assert actual["persisted"] == 1 and actual["skipped"] == 1
    for lot in batches:
        history = json.loads((tmp_path / lot / "artifacts/integration/history.json").read_text())
        assert len(history) == 1
    # A corrected submission for the same batch is evaluated against existing history.
    write_csv(first, [rows["LATINA"]])
    actual = collect(tmp_path, inbox=inbox)
    assert actual["persisted"] == 0 and actual["rejected"] == 0
    assert status(tmp_path)["counts"]["INGESTED"] == 2


def test_unknown_submission_and_empty_batch(tmp_path):
    source, _ = workspace(tmp_path)
    result = split(tmp_path, source)
    inbox = tmp_path / "submissions"
    write_csv(inbox / "unknown.csv", [])
    write_csv(inbox / result["batches"][0]["csv"], [])
    report = collect(tmp_path, inbox=inbox)
    assert len(report["errors"]) == 1 and report["persisted"] == 0
    assert status(tmp_path)["counts"]["INGESTED"] == 1


def test_effort_budget_and_hard_cap():
    assert list(_chunks([("a", 3), ("b", 3), ("c", 1)], 3, 5)) == [["a"], ["b", "c"]]
    assert list(_chunks([("a", 1), ("b", 1)], 1, 10)) == [["a"], ["b"]]


def test_split_without_directory_rename_and_resume_after_failure(tmp_path, monkeypatch):
    source, _ = workspace(tmp_path)
    real_zip = distributed.ZipFile
    real_rename = Path.rename

    def deny_directory_rename(self, target):
        if self.is_dir():
            raise PermissionError(5, "simulated Windows directory lock")
        return real_rename(self, target)

    def fail_zip(*args, **kwargs):
        raise PermissionError(5, "simulated ZIP write interruption")

    monkeypatch.setattr(Path, "rename", deny_directory_rename)
    monkeypatch.setattr(distributed, "ZipFile", fail_zip)
    with pytest.raises(PermissionError):
        split(tmp_path, source)
    assert status(tmp_path)["total"] == 0
    pending, = (tmp_path / "reviews/distributed/batches").iterdir()
    assert (pending / "manifest.json").is_file()
    assert not (pending / "batch.json").exists()

    monkeypatch.setattr(distributed, "ZipFile", real_zip)
    result = split(tmp_path, source)
    assert result["added"] == 2
    assert split(tmp_path, source)["added"] == 0
    for batch in result["batches"]:
        with ZipFile(batch["zip"]) as archive:
            assert archive.testzip() is None
            assert json.loads(archive.read("batch.json"))["batch_id"] == batch["batch_id"]


def test_split_preserves_completed_batch_on_later_failure(tmp_path, monkeypatch):
    source, _ = workspace(tmp_path)
    original = distributed._publish_batch

    def fail_second(root, workspace, manifest, entry, pages):
        if entry["lot"] == "VERONA":
            raise PermissionError(5, "simulated later failure")
        return original(root, workspace, manifest, entry, pages)

    monkeypatch.setattr(distributed, "_publish_batch", fail_second)
    with pytest.raises(PermissionError):
        split(tmp_path, source)
    completed, = status(tmp_path)["batches"]
    path = Path(completed["zip"])
    original_zip = path.read_bytes()
    monkeypatch.setattr(distributed, "_publish_batch", original)
    result = split(tmp_path, source)
    assert result["added"] == 1
    assert path.read_bytes() == original_zip
    assert status(tmp_path)["total"] == 2
