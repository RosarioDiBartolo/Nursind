"""Selective event publication retains verified pages across parser versions."""
import csv
import json
import shutil
from pathlib import Path

import pytest

from core.events.extraction import page_analysis, page_checkpoint, service, versioning
from core.events.extraction.selective_pages import is_complete_page
from tests.extract_events_manifest_fixtures import build_manifest_row
from tests.test_structural_engines import document


def _fixture(tmp_path):
    source, output = tmp_path / "input", tmp_path / "events"
    row = build_manifest_row(source, employee="Test", employee_id="emp",
                             file_id="sample", file_name="giugno24.pdf", full_text="")
    complete = document([[(10, "17"), (28, "Lu"), (70, "E0800"), (110, "U1512")]])
    incomplete = document([[(10, "18"), (28, "Ma"), (70, "E08:7?")]])
    pages = []
    for no, data in enumerate((complete, incomplete), 1):
        page = data["layout"]["pages"][0]
        page["page_no"] = no
        for line in page["lines"]:
            line["line_id"] = line["line_id"].replace("p1_", f"p{no}_")
        pages.append(page)
    path = source / row["doc_json"]
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["layout"]["pages"] = pages
    payload["document"].update(page_count=2, full_text="\n".join(
        data["document"]["full_text"] for data in (complete, incomplete)))
    path.write_text(json.dumps(payload), encoding="utf-8")
    return row, output, {"input_dir": str(source), "output_dir": str(output)}


def _rows(path):
    with Path(path).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def _manifest(output):
    return json.loads((output / versioning.MANIFEST_NAME).read_text(encoding="utf-8"))


def test_selective_retains_complete_page_and_original_version_without_checkpoint(tmp_path, monkeypatch):
    row, output, kwargs = _fixture(tmp_path)
    service.process_many_text_rows([row], **kwargs)
    first = _manifest(output)
    old_pages = _rows(output / "pages.csv")
    assert is_complete_page(old_pages[0])
    assert not is_complete_page(old_pages[1])
    old_events = [r for r in _rows(output / "events.csv") if r["source_page_no"] == "1"]
    assert len(old_events) == 2
    old_evidence = json.loads((output / "page_evidence.jsonl").read_text(encoding="utf-8").splitlines()[0])
    shutil.rmtree(output / ".page_checkpoints")
    changed = {**versioning.current_parser(), "code_fingerprint": "f" * 64}
    for module in (service, versioning, page_checkpoint):
        monkeypatch.setattr(module, "current_parser", lambda: changed)
    seen = []
    original = page_analysis.choose_page_parser

    def track(*args, **kwargs):
        seen.append(args[3])
        return original(*args, **kwargs)

    monkeypatch.setattr(page_analysis, "choose_page_parser", track)
    second = service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True)
    assert seen == [2]
    assert second["stats"]["pages_retained"] == 1
    assert second["stats"]["pages_reparsed"] == 1
    assert [r for r in _rows(output / "events.csv") if r["source_page_no"] == "1"] == old_events
    assert _rows(output / "pages.csv")[0] == old_pages[0]
    assert json.loads((output / "page_evidence.jsonl").read_text(encoding="utf-8").splitlines()[0]) == old_evidence
    manifest = _manifest(output)
    assert manifest["mixed_parser_versions"]
    assert versioning.page_parser_run(manifest, old_pages[0]["page_ref"])["run_id"] == first["run_id"]
    assert versioning.page_parser_run(manifest, old_pages[1]["page_ref"])["run_id"] == manifest["run_id"]
    # Repeated explicit retries must not reuse the previous incomplete checkpoint,
    # even with the same parser version; retained provenance must not drift.
    seen.clear()
    third = service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True)
    assert seen == [2]
    assert third["stats"]["pages_retained"] == 1
    assert versioning.page_parser_run(_manifest(output), old_pages[0]["page_ref"])["run_id"] == first["run_id"]
    page_checkpoint._version.cache_clear()


def test_selective_invalid_baseline_does_not_replace_events(tmp_path):
    row, output, kwargs = _fixture(tmp_path)
    service.process_many_text_rows([row], **kwargs)
    events = (output / "events.csv").read_bytes()
    manifest = (output / versioning.MANIFEST_NAME).read_bytes()
    (output / "page_evidence.jsonl").unlink()
    with pytest.raises(ValueError, match="missing artifacts"):
        service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True)
    assert (output / "events.csv").read_bytes() == events
    assert (output / versioning.MANIFEST_NAME).read_bytes() == manifest


@pytest.mark.parametrize("quality,review,expected", [
    ("COMPLETE", False, True), ("EMPTY_VALID", False, True),
    ("NON_ATTENDANCE", False, True), ("PARTIAL", True, False),
    ("UNRECOGNIZED", True, False), ("AMBIGUOUS", True, False),
    ("PARSER_ERROR", True, False), ("EXTRACTION_ERROR", True, False),
    ("COMPLETE", True, False), ("UNKNOWN", False, False),
])
def test_page_selection_uses_quality_not_event_count(quality, review, expected):
    assert is_complete_page({"quality_state": quality, "review_required": review,
                             "decision": "parsed", "events_extracted": 0}) is expected


def test_selective_repairs_stale_report_and_preserves_complete_page(tmp_path):
    row, output, kwargs = _fixture(tmp_path)
    report_path = output / "extract_events.report.json"
    service.process_many_text_rows([row], **kwargs, baseline_report_path=str(report_path))
    first = _manifest(output)
    old_events = [r for r in _rows(output / "events.csv") if r["source_page_no"] == "1"]
    report = json.loads(report_path.read_text(encoding="utf-8"))
    report["inputs"]["parser_run"]["run_id"] = "interrupted-old-report"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    for _ in range(2):
        result = service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True,
                                                baseline_report_path=str(report_path))
        assert result["stats"]["pages_retained"] == 1
        assert [r for r in _rows(output / "events.csv") if r["source_page_no"] == "1"] == old_events
        manifest = _manifest(output)
        assert versioning.page_parser_run(manifest, _rows(output / "pages.csv")[0]["page_ref"])["run_id"] == first["run_id"]
        assert json.loads(report_path.read_text(encoding="utf-8"))["inputs"]["parser_run"]["run_id"] == manifest["run_id"]


def test_publication_does_not_remove_staging_directory(tmp_path, monkeypatch):
    row, output, kwargs = _fixture(tmp_path)
    original = Path.rmdir
    def deny_staging_removal(path):
        if path.name == ".publication":
            raise PermissionError("Drive denies directory removal")
        return original(path)
    monkeypatch.setattr(Path, "rmdir", deny_staging_removal)
    for _ in range(2):
        service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True)
    assert len(_rows(output / "events.csv")) == 2
    assert not (output / ".publication/pending.json").exists()


def test_report_rolls_back_with_events_on_publication_failure(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from core.events.extraction import stream_outputs
    row, output, kwargs = _fixture(tmp_path)
    report_path = output / "extract_events.report.json"
    service.process_many_text_rows([row], **kwargs, baseline_report_path=str(report_path))
    before = {p: p.read_bytes() for p in (report_path, output / "events.csv", output / versioning.MANIFEST_NAME)}
    original = stream_outputs.atomic_output
    failed = False
    @contextmanager
    def fail_report_once(path, *args, **kw):
        nonlocal failed
        if Path(path) == report_path and not failed:
            failed = True
            raise PermissionError("report locked")
        with original(path, *args, **kw) as handle:
            yield handle
    monkeypatch.setattr(stream_outputs, "atomic_output", fail_report_once)
    with pytest.raises(PermissionError, match="report locked"):
        service.process_many_text_rows([row], **kwargs, only_incomplete_pages=True,
                                       baseline_report_path=str(report_path))
    assert all(p.read_bytes() == data for p, data in before.items())
