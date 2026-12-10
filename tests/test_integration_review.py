"""Review packages use original PDF pages and the existing integration contract."""
import csv
import json
from hashlib import sha256

import pytest

fitz = pytest.importorskip("fitz")

from core.integration import review
from core.integration.validation import FIELDS


def setup_lot(tmp_path, monkeypatch):
    run = tmp_path / "run"
    root = run / "LOT" / "artifacts"
    (root / "events").mkdir(parents=True)
    for name in ("pages.csv", "events.csv", "page_evidence.jsonl"):
        (root / "events" / name).touch()
    docs = root / "documents/docs"
    docs.mkdir(parents=True)
    pdf = tmp_path / "original.pdf"
    with fitz.open() as doc:
        for i in range(1, 5):
            page = doc.new_page()
            page.insert_text((72, 72), f"Page {i}")
        doc.save(str(pdf))
    digest = sha256(pdf.read_bytes()).hexdigest()
    (docs / "card.json").write_text(json.dumps({
        "source": {"local": True, "drive_path": str(pdf)},
        "extraction": {"source_sha256": digest},
    }))
    def view(number, status, complete=False):
        ref = f"docs/card.json#p{number}"
        return dict(page=dict(page_ref=ref, page_no=number, source_doc_json="docs/card.json",
                              source_digest=digest, quality_state=status),
                    revision=f"rev{number}", effective_complete=complete,
                    protected_events=[{"event_kind": "E", "event_time_hhmm": "07:30"}],
                    row_dates={"line1": {"date": "2020-11-12"}}, open_targets=["event:1"])
    views = [view(1, "PARTIAL"), view(2, "AMBIGUOUS"),
             view(3, "COMPLETE"), view(4, "PARTIAL", True)]
    monkeypatch.setattr(review, "snapshot", lambda root: {
        "pages": views, "history": [{"page_ref": "docs/card.json#p1", "status": "active"}]})
    return run, root, pdf


def test_create_and_append(tmp_path, monkeypatch):
    run, root, _ = setup_lot(tmp_path, monkeypatch)
    out = tmp_path / "review"
    result = review.create_review(run, lot="LOT", limit=1, out=out)
    assert result["added"] == 1
    manifest = json.loads((out / "manifest.json").read_bytes())
    p, = manifest["pages"]
    assert p["original_page"] == 1 and p["revision"] == "rev1"
    with fitz.open(str(out / p["pdf"])) as single:
        assert len(single) == 1 and single[0].get_text().strip() == "Page 1"
    context = json.loads((out / p["context"]).read_bytes())
    assert context["protected_events"][0]["event_kind"] == "E"
    assert context["history"][0]["status"] == "active"
    assert manifest["lots"][0]["csv"] == "LOT/integration.csv"
    assert p["pdf"].startswith("LOT/pages/")
    assert p["context"].startswith("LOT/context/")
    csv_path = out / manifest["lots"][0]["csv"]
    with csv_path.open(newline="") as stream:
        assert next(csv.reader(stream)) == [*FIELDS, "depends_on"]
    with csv_path.open("a", encoding="utf-8") as stream:
        stream.write("agent-work\n")
    before = csv_path.read_bytes()
    result = review.add_pages(out, lot="LOT", refs=["docs/card.json#p2", "docs/card.json#p1"])
    assert result["added"] == 1 and result["skipped"] == 1
    assert csv_path.read_bytes() == before
    manifest = json.loads((out / "manifest.json").read_bytes())
    assert [p["original_page"] for p in manifest["pages"]] == [1, 2]
    retry = review.create_review(run, out=out)
    assert retry["added"] == 0 and retry["total_pages"] == 2
    assert csv_path.read_bytes() == before


def test_automatic_selection_and_source_mismatch(tmp_path, monkeypatch):
    run, root, pdf = setup_lot(tmp_path, monkeypatch)
    result = review.create_review(run, out=tmp_path / "review")
    assert result["added"] == 2
    assert any(e["code"] == "page_not_allowed" for e in result["errors"])
    result = review.add_pages(tmp_path / "review", lot="LOT", refs=["docs/card.json#p3"])
    assert result["added"] == 0
    pdf.write_bytes(b"changed")
    result = review.create_review(run, out=tmp_path / "bad")
    assert result["added"] == 0
    assert any(e["code"] == "source_pdf_hash_mismatch" for e in result["errors"])


def test_incomplete_run_and_missing_hash(tmp_path, monkeypatch):
    run, root, _ = setup_lot(tmp_path, monkeypatch)
    (root / "events/pages.csv").unlink()
    result = review.create_review(run, out=tmp_path / "review")
    assert result["added"] == 0
    assert result["errors"][0]["code"] == "incomplete_run"
    (root / "events/pages.csv").touch()
    doc = root / "documents/docs/card.json"
    payload = json.loads(doc.read_bytes())
    payload["extraction"] = {}
    doc.write_text(json.dumps(payload))
    result = review.create_review(run, out=tmp_path / "nohash")
    assert result["added"] == 0
    assert any(e["code"] == "source_hash_unavailable" for e in result["errors"])


def test_manual_selection_does_not_export_other_pages(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    out = tmp_path / "review"
    result = review.create_review(run, lot="LOT", refs=["docs/card.json#p1"], out=out)
    assert result["added"] == 1
    manifest = json.loads((out / "manifest.json").read_bytes())
    assert [p["original_page"] for p in manifest["pages"]] == [1]
    result = review.add_pages(out, lot="LOT", refs=["docs/card.json#p2"])
    assert result["added"] == 1
    manifest = json.loads((out / "manifest.json").read_bytes())
    assert [p["original_page"] for p in manifest["pages"]] == [1, 2]


def test_review_progress_logging(tmp_path, monkeypatch, caplog):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    with caplog.at_level("INFO", logger=review.__name__):
        result = review.create_review(run, lot="LOT", limit=1, out=tmp_path / "review")
    assert result["added"] == 1
    assert "Lotto selezionato direttamente" in caplog.text
    assert "Ricerca lotti nella run" not in caplog.text
    assert "contesto pronto" in caplog.text
    assert "PDF pronto" in caplog.text
    assert "totale 1/1" in caplog.text
    assert "Review pubblicata" in caplog.text


def test_discovery_prunes_artifacts_and_reviews(tmp_path, monkeypatch):
    run, root, _ = setup_lot(tmp_path, monkeypatch)
    nested = run / "group" / "NESTED" / "artifacts"
    (nested / "events").mkdir(parents=True)
    (root / "documents" / "fake" / "artifacts" / "events").mkdir(parents=True)
    (run / "reviews" / "fake" / "artifacts" / "events").mkdir(parents=True)
    assert review.discover_lots(run) == {"LOT": root, "group/NESTED": nested}


def test_single_lot_never_scans_run(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected global discovery")
    monkeypatch.setattr(review, "discover_lots", forbidden)
    out = tmp_path / "review"
    assert review.create_review(run, lot="LOT", limit=1, out=out)["added"] == 1
    assert review.add_pages(out, lot="LOT", refs=["docs/card.json#p2"])["added"] == 1


def test_global_discovery_runs_once(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    original = review.discover_lots
    calls = []
    def track(path):
        calls.append(path)
        return original(path)
    monkeypatch.setattr(review, "discover_lots", track)
    assert review.create_review(run, limit=1, out=tmp_path / "review")["added"] == 1
    assert len(calls) == 1


def test_pdf_export_error_exposes_cause(tmp_path, monkeypatch, caplog):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    def fail(*args):
        raise RuntimeError("synthetic PDF failure")
    monkeypatch.setattr(review, "write_page", fail)
    result = review.create_review(run, lot="LOT", out=tmp_path / "review")
    error = result["errors"][0]
    assert error["code"] == "pdf_export_failed"
    assert error["phase"] == "pdf_export"
    assert error["exception"] == "RuntimeError"
    assert error["detail"] == "synthetic PDF failure"
    assert "synthetic PDF failure" in caplog.text


def test_context_write_error_is_distinct(tmp_path, monkeypatch, caplog):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    original = review.write_json
    def fail(path, data):
        if "/context/" in str(path).replace("\\", "/"):
            raise OSError("synthetic write failure")
        return original(path, data)
    monkeypatch.setattr(review, "write_json", fail)
    result = review.create_review(run, lot="LOT", out=tmp_path / "review")
    assert result["errors"][0]["code"] == "context_write_failed"
    assert "synthetic write failure" in caplog.text


def test_lot_paths_keep_original_names(tmp_path):
    root = tmp_path / "2_LA SPEZIA" / "artifacts"
    manifest = {"lots": []}
    entry = review._lot_entry(manifest, "2_LA SPEZIA", root)
    assert entry["csv"] == "2_LA SPEZIA/integration.csv"
    nested = review._lot_entry(manifest, "group/LATINA", tmp_path / "group/LATINA/artifacts")
    assert nested["csv"] == "group/LATINA/integration.csv"


def test_existing_review_keeps_legacy_lot_path(tmp_path):
    root = tmp_path / "LOT" / "artifacts"
    old = {"lot": "LOT", "artifacts": str(root), "csv": "lots/lot-abc/integration.csv"}
    manifest = {"lots": [old]}
    assert review._lot_entry(manifest, "LOT", root) == old
    assert len(manifest["lots"]) == 1


def test_persistent_default_adds_lots_and_pages(tmp_path, monkeypatch):
    import shutil

    run, root, _ = setup_lot(tmp_path, monkeypatch)
    first = review.create_review(run, lot="LOT", limit=1)
    out = run / "reviews"
    assert first["review"] == str(out)
    csv_path = out / "LOT/integration.csv"
    with csv_path.open("a", encoding="utf-8") as stream:
        stream.write("agent-work\n")
    before = csv_path.read_bytes()
    agents = out / "AGENTS.md"
    agents.write_text("custom instructions", encoding="utf-8")
    second = review.create_review(run, lot="LOT", limit=1)
    assert second["added"] == 1 and second["total_pages"] == 2
    shutil.copytree(root, run / "OTHER/artifacts")
    third = review.create_review(run, lot="OTHER", limit=1)
    assert third["review"] == str(out)
    assert third["added"] == 1 and third["total_pages"] == 3
    assert (out / "OTHER/integration.csv").is_file()
    assert csv_path.read_bytes() == before
    assert agents.read_text(encoding="utf-8") == "custom instructions"
    assert not (out / "lots").exists()
    assert not list(out.glob("review-*"))
    manifest = json.loads((out / "manifest.json").read_bytes())
    assert {p["lot"] for p in manifest["pages"]} == {"LOT", "OTHER"}


def test_legacy_packages_are_preserved(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    legacy = run / "reviews/review-old"
    review.create_review(run, lot="LOT", limit=1, out=legacy)
    previous = (legacy / "manifest.json").read_bytes()
    result = review.create_review(run, lot="LOT", limit=1)
    assert result["added"] == 1
    assert (run / "reviews/manifest.json").is_file()
    assert (legacy / "manifest.json").read_bytes() == previous


def test_reject_unrelated_existing_destination(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    out = tmp_path / "existing"
    out.mkdir()
    (out / "integration.csv").write_text("do not touch", encoding="utf-8")
    with pytest.raises(ValueError, match="senza manifest"):
        review.create_review(run, lot="LOT", out=out)
    assert (out / "integration.csv").read_text(encoding="utf-8") == "do not touch"


def test_reject_orphan_legacy_lock(tmp_path, monkeypatch):
    run, _, _ = setup_lot(tmp_path, monkeypatch)
    out = run / "reviews"
    out.mkdir()
    lock = out / ".review-orphan.lock"
    lock.write_bytes(b"0")
    with pytest.raises(ValueError, match="senza manifest"):
        review.create_review(run, lot="LOT", limit=1)
    assert lock.read_bytes() == b"0"
    assert not (out / "manifest.json").exists()
