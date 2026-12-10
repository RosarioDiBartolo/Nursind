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
    (root / "events/pages.csv").unlink()
    result = generate(tmp_path, lot="LOT")
    assert result["added"] == 0
    assert result["export_errors"][0]["code"] == "incomplete_run"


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
