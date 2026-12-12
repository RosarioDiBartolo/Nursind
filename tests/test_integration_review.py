"""PDF identity, export failure diagnostics and lot discovery."""
import pytest
from core.integration import review
from core.integration.distributed import generate
from test_distributed_review import setup_lot


def test_source_pdf_mismatch(tmp_path):
    root, _ = setup_lot(tmp_path, "LOT")
    (root.parent / "source.pdf").write_bytes(b"changed")
    result = generate(tmp_path, lot="LOT")
    assert result["added"] == 0
    assert any(e["code"] == "source_pdf_hash_mismatch" for e in result["export_errors"])


def test_incomplete_run(tmp_path):
    root, _ = setup_lot(tmp_path, "LOT")
    (root / "parsed/run_manifest.json").unlink()
    result = generate(tmp_path, lot="LOT")
    assert result["added"] == 0
    assert result["export_errors"][0]["code"] == "incomplete_run"


def test_generate_after_legacy_retirement(tmp_path):
    import shutil
    from core.semantic.source import adopt_existing

    root, _ = setup_lot(tmp_path, "LOT")
    adopt_existing(root)
    shutil.rmtree(root / "events")
    result = generate(tmp_path, lot="LOT")
    assert not result["export_errors"]
    assert result["pages"] == 1
    assert result["added"] == 1


def test_pdf_export_error_exposes_cause(tmp_path, monkeypatch, caplog):
    setup_lot(tmp_path, "LOT")
    def fail(*args):
        raise RuntimeError("synthetic PDF failure")
    monkeypatch.setattr(review, "write_page", fail)
    result = generate(tmp_path, lot="LOT")
    error = result["export_errors"][0]
    assert error["code"] == "pdf_export_failed"
    assert error["phase"] == "pdf_export"
    assert error["exception"] == "RuntimeError"
    assert error["detail"] == "synthetic PDF failure"
    assert "synthetic PDF failure" in caplog.text


def test_discovery_prunes_artifacts_and_review(tmp_path):
    root, _ = setup_lot(tmp_path, "LOT")
    nested = tmp_path / "group" / "NESTED" / "artifacts"
    (nested / "events").mkdir(parents=True)
    (root / "documents/fake/artifacts/events").mkdir(parents=True)
    (tmp_path / "review/fake/artifacts/events").mkdir(parents=True)
    assert review.discover_lots(tmp_path) == {"LOT": root, "group/NESTED": nested}


def test_single_lot_never_scans_run(tmp_path, monkeypatch, caplog):
    setup_lot(tmp_path, "LOT")
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected global discovery")
    monkeypatch.setattr(review, "discover_lots", forbidden)
    with caplog.at_level("INFO"):
        result = generate(tmp_path, lot="LOT", limit=1)
    assert result["added"] == 1
    assert "Lotto selezionato direttamente" in caplog.text
    assert "PDF pronto" in caplog.text
    assert "stato=success" in caplog.text


def test_generate_reads_canonical_and_opens_pdf_once_across_batches(tmp_path, monkeypatch):
    import json
    from zipfile import ZipFile
    import fitz
    from core.semantic import publication, source
    from core.integration import distributed

    setup_lot(tmp_path, "LOT", page_count=5)
    source.adopt_existing(tmp_path / "LOT/artifacts")
    counts = dict(canonical=0, revision=0, pdf=0, source=0, page=0, published=0)

    def count(module, name, key):
        original = getattr(module, name)
        def counted(*args, **kwargs):
            counts[key] += 1
            return original(*args, **kwargs)
        monkeypatch.setattr(module, name, counted)

    count(publication, "_read_document", "canonical")
    count(source, "current_parsed", "revision")
    count(review, "open_pdf", "pdf")
    count(review, "source_pdf", "source")
    count(review, "write_page", "page")
    original = distributed._publish_batch
    def publish(*args, **kwargs):
        # The first ZIP is published before the entire lot is exported.
        if counts["published"] == 0:
            assert counts["page"] < 5
        counts["published"] += 1
        return original(*args, **kwargs)
    monkeypatch.setattr(distributed, "_publish_batch", publish)
    result = generate(tmp_path, lot="LOT", max_pages=2, budget=30)
    assert not result["export_errors"]
    assert result["added"] == 3 and result["pages"] == 5
    assert counts == dict(canonical=1, revision=1, pdf=1, source=1, page=5, published=3)
    seen = []
    for batch in result["batches"]:
        with ZipFile(batch["zip"]) as z:
            assert z.testzip() is None
            manifest = json.loads(z.read("manifest.json"))
            for entry in manifest["pages"]:
                context = json.loads(z.read(entry["context"]))
                assert context["revision"] == entry["revision"]
                assert context["page"]["page_ref"] == entry["page_ref"]
                assert context["semantic_entities"] and context["gap_report"]
                with fitz.open(stream=z.read(entry["pdf"]), filetype="pdf") as doc:
                    assert len(doc) == 1
                    assert f"page {entry['original_page']}" in doc[0].get_text()
                seen.append(entry["original_page"])
    assert seen == [1, 2, 3, 4, 5]
    assert generate(tmp_path, lot="LOT")["added"] == 0
    assert counts["pdf"] == counts["source"] == 1


def test_generate_limit_and_missing_page_never_open_unneeded_pdf(tmp_path, monkeypatch):
    setup_lot(tmp_path, "LOT", page_count=4)
    opened = []
    original = review.write_page
    def counted(pdf, number):
        opened.append(number)
        return original(pdf, number)
    monkeypatch.setattr(review, "write_page", counted)
    result = generate(tmp_path, lot="LOT", limit=1, refs=["docs/card.json#p3"])
    assert result["pages"] == 1 and opened == [3]
    result = generate(tmp_path, lot="LOT", refs=["docs/card.json#p3"])
    assert result["pages"] == 0 and not result["export_errors"]
    result = generate(tmp_path, lot="LOT", refs=["docs/card.json#p99"])
    assert result["pages"] == 0 and opened == [3]
    assert result["export_errors"][0]["code"] == "page_not_found_or_not_allowed"


def test_generate_continues_after_one_page_export_failure(tmp_path, monkeypatch):
    setup_lot(tmp_path, "LOT", page_count=3)
    original = review.write_page
    def fail_one(pdf, number):
        if number == 2:
            raise RuntimeError("one bad page")
        return original(pdf, number)
    monkeypatch.setattr(review, "write_page", fail_one)
    result = generate(tmp_path, lot="LOT", max_pages=1)
    assert result["pages"] == 2 and result["added"] == 2
    assert len(result["export_errors"]) == 1
    assert result["export_errors"][0]["page_ref"] == "docs/card.json#p2"
    monkeypatch.setattr(review, "write_page", original)
    result = generate(tmp_path, lot="LOT")
    assert result["pages"] == 1
    assert not result["export_errors"]
