"""Lot-local generation, manifest authorization and real semantic ingest."""
import csv
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

import pytest

from core.integration import distributed
from core.integration.distributed import collect, generate, status, _chunks
from core.integration.service import snapshot
from core.integration.validation import FIELDS, SPATIAL_FIELDS
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from test_semantic_pipeline import publish, publish_parsed, REF, DAY


def setup_lot(run, lot, *, page_count=1):
    import fitz
    root = run / lot / "artifacts"
    publish(root, page_count=page_count)
    pdf = root.parent / "source.pdf"
    with fitz.open() as doc:
        for number in range(1, page_count + 1):
            page = doc.new_page(width=100, height=200)
            page.insert_text((5, 25), "12 E07:30 U14:00", fontsize=9)
            page.insert_text((5, 45), f"page {number}", fontsize=9)
        doc.save(str(pdf))
    path = root / "documents/docs/card.json"
    payload = json.loads(path.read_text())
    payload["source"] = dict(local=True, drive_path=str(pdf))
    payload["extraction"]["source_sha256"] = sha256(pdf.read_bytes()).hexdigest()
    path.write_text(json.dumps(payload))
    publish_parsed(root)
    view = next(v for v in snapshot(root)["pages"] if v["page"]["page_ref"] == REF)
    target = next(k for k, v in view["targets"].items() if v["kind"] == "event")
    row = dict(page_ref=REF, revision=view["revision"], target=target,
               date=DAY, time="14:00", direction="U", word_indices="[30]")
    return root, row


def csv_path(batch):
    return Path(batch["zip"]).with_suffix(".csv")


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, [*FIELDS, "depends_on", *SPATIAL_FIELDS])
        writer.writeheader()
        writer.writerows(rows)


def test_batches_scoped_and_repeatable(tmp_path):
    setup_lot(tmp_path, "LATINA")
    setup_lot(tmp_path, "VERONA")
    result = generate(tmp_path, max_pages=1)
    assert result["added"] == 2 and result["pages"] == 2
    assert not result["export_errors"]
    assert generate(tmp_path)["added"] == 0
    assert status(tmp_path)["counts"]["PENDING"] == 2
    assert not (tmp_path / "reviews").exists()
    for batch in result["batches"]:
        lot = batch["lot"]
        name = f"batch_{lot}_1"
        path = tmp_path / lot / "review/batches" / name
        assert Path(batch["zip"]) == path / (name + ".zip")
        assert batch["batch_id"] != name
        assert not csv_path(batch).exists()
        with ZipFile(batch["zip"]) as z:
            assert z.testzip() is None
            manifest = json.loads(z.read("manifest.json"))
            entry, = manifest["lots"]
            page, = manifest["pages"]
            assert entry["lot"] == page["lot"] == lot
            assert page["csv"] == entry["csv"] == batch["csv"]
            assert page["pdf"] in z.namelist() and page["context"] in z.namelist()
            assert len(z.read(batch["csv"]).splitlines()) == 1
            assert batch["csv"] in z.read("AGENTS.md").decode()
            assert json.loads(z.read("batch.json"))["batch_id"] == batch["batch_id"]
    assert collect(tmp_path)["total"] == 0
    assert status(tmp_path, lot="LATINA")["total"] == 1


def test_collect_authorized_partial_strict_and_merge(tmp_path):
    root, row = setup_lot(tmp_path, "LATINA")
    batch, = generate(tmp_path, lot="LATINA")["batches"]
    path = csv_path(batch)
    write_csv(path, [row, {**row, "revision": "outside-scope"}])
    preview = collect(tmp_path, ingest=False)
    assert preview["accepted"] == 1 and preview["rejected"] == 1
    assert not (root / "integration/history.json").exists()
    strict = collect(tmp_path, strict=True)
    assert strict["errors"] and strict["persisted"] == 0
    actual = collect(tmp_path)
    assert actual["persisted"] == 1 and actual["rejected"] == 1 and not actual["errors"]
    report = json.loads((Path(actual["results"][0]["report_dir"]) / "report.json").read_text())
    assert report["counts"]["PAGE_NOT_AUTHORIZED"] == 1
    assert collect(tmp_path)["skipped"] == 1
    assert status(tmp_path)["counts"]["PARTIAL"] == 1
    history = json.loads((root / "integration/history.json").read_text())
    assert len(history) == 1 and history[0]["batch_id"] == batch["batch_id"]
    write_csv(path, [row])
    actual = collect(tmp_path)
    assert actual["persisted"] == 0 and actual["rejected"] == 0
    assert status(tmp_path)["counts"]["INGESTED"] == 1
    merge_integrations(root)
    page = next(read_documents(root, "effective"))["pages"][0]
    assert len([e for e in page["entities"] if e["type"] == "event"]) == 2
    assert page["quality"]["effective_complete"]
    assert generate(tmp_path)["added"] == 0


def test_empty_submission_creates_residual_batch_without_overwrite(tmp_path):
    setup_lot(tmp_path, "LATINA")
    first, = generate(tmp_path)["batches"]
    path = Path(first["zip"])
    original_zip = path.read_bytes()
    write_csv(csv_path(first), [])
    assert collect(tmp_path)["persisted"] == 0
    assert status(tmp_path)["counts"]["INGESTED"] == 1
    second, = generate(tmp_path)["batches"]
    assert second["name"] == "batch_LATINA_2"
    assert second["batch_id"] != first["batch_id"]
    assert path.read_bytes() == original_zip
    assert generate(tmp_path)["added"] == 0


def test_interrupted_zip_does_not_publish_or_reuse_number(tmp_path, monkeypatch):
    setup_lot(tmp_path, "LATINA")
    real_zip = distributed.ZipFile
    def fail(*args, **kwargs):
        raise PermissionError("simulated ZIP interruption")
    monkeypatch.setattr(distributed, "ZipFile", fail)
    with pytest.raises(PermissionError):
        generate(tmp_path)
    assert status(tmp_path)["total"] == 0
    monkeypatch.setattr(distributed, "ZipFile", real_zip)
    batch, = generate(tmp_path)["batches"]
    assert batch["name"] == "batch_LATINA_2"
    assert generate(tmp_path)["added"] == 0


def test_manifest_tampering_is_rejected(tmp_path):
    root, row = setup_lot(tmp_path, "LATINA")
    batch, = generate(tmp_path)["batches"]
    write_csv(csv_path(batch), [row])
    path = csv_path(batch).parent / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["pages"][0]["revision"] = "other"
    path.write_text(json.dumps(manifest))
    result = collect(tmp_path)
    assert result["errors"] and result["persisted"] == 0
    assert not (root / "integration/history.json").exists()


def test_effort_budget_and_hard_cap():
    assert list(_chunks([("a", 3), ("b", 3), ("c", 1)], 3, 5)) == [["a"], ["b", "c"]]
    assert list(_chunks([("a", 1), ("b", 1)], 1, 10)) == [["a"], ["b"]]


def test_collect_loads_lot_once_and_sees_prior_batch(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from core.integration import service
    root, row = setup_lot(tmp_path, "LATINA")
    first, = generate(tmp_path)["batches"]
    write_csv(csv_path(first), [])
    assert collect(tmp_path)["persisted"] == 0
    second, = generate(tmp_path)["batches"]
    write_csv(csv_path(first), [row])
    write_csv(csv_path(second), [row])

    reads = []
    original = service.current
    @contextmanager
    def counted(root, **kwargs):
        reads.append(root)
        with original(root, **kwargs) as state:
            yield state
    monkeypatch.setattr(service, "current", counted)
    result = collect(tmp_path)
    assert reads == [root]
    assert result["total"] == 2 and result["persisted"] == 1
    assert result["rejected"] == 0 and not result["errors"]
    assert len(json.loads((root / "integration/history.json").read_text())) == 1
    assert collect(tmp_path)["skipped"] == 2
    assert reads == [root]


def test_collect_failed_history_write_does_not_pollute_session(tmp_path, monkeypatch):
    from core.integration import service
    root, row = setup_lot(tmp_path, "LATINA")
    first, = generate(tmp_path)["batches"]
    write_csv(csv_path(first), [])
    collect(tmp_path)
    second, = generate(tmp_path)["batches"]
    for batch in (first, second):
        write_csv(csv_path(batch), [row])
    original = service.write_json
    calls = []
    def fail_first(path, data):
        if Path(path).name == "history.json":
            calls.append(path)
            if len(calls) == 1:
                raise OSError("simulated failed history write")
        return original(path, data)
    monkeypatch.setattr(service, "write_json", fail_first)
    result = collect(tmp_path)
    assert len(calls) == 2
    assert len(result["errors"]) == 1 and result["persisted"] == 1
    history = json.loads((root / "integration/history.json").read_text())
    assert len(history) == 1 and history[0]["batch_id"] == second["batch_id"]
