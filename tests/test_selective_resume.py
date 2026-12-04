from pathlib import Path
import os

import pytest

from core.config import PipelineConfig
from core.documents.options import ExtractDocumentsFromIndexOptions
from core.documents.service import prepare_extraction_run, apply_extraction_result
from core.drive.index import MapIndex
from core.drive.io_json import write_json
from core.drive.schema import IndexFile
from core.tools.consegna.resume_plan import document_audit, stage_status
from core.tools.consegna.resume_outputs import replace_stage


def config(tmp_path):
    return PipelineConfig(config_path=tmp_path / "pipeline.json",
                          repository_root=Path(__file__).resolve().parents[1], name="Test",
                          output_dir_stem=tmp_path / "artifacts", drive_root_id="root")


def test_selected_document_ids_do_not_include_other_source_documents(tmp_path):
    source = tmp_path / "scan.json"
    MapIndex.generate_index("root", 1, {key: {"employee": "Test", "file_id": key}
                                        for key in ("a", "b")}).save_index(str(source))
    options = ExtractDocumentsFromIndexOptions(
        out=str(tmp_path / "documents"), index=str(source), included="included.json",
        excluded="excluded.json", task_engine=False, file_ids=("b",),
    )
    state = prepare_extraction_run(options)
    assert [item["file_id"] for item in state["docs"]] == ["b"]
    assert set(state["source"].files) == {"a", "b"}


def test_failed_recovery_retains_existing_usable_document_and_reports_failure(tmp_path):
    write_json(str(tmp_path / 'docs/file.json'), {'old': True})
    included = {"file": IndexFile(employee="Test", file_id="file")}
    rows = {"file": {"doc_json": "docs/file.json"}}
    items = []
    stats = {"failed": 0, "download_failed": 0}
    apply_extraction_result(
        {"status": "failed", "stage": "download", "reason": "network",
         "doc": {"file_id": "file"}},
        stats=stats, items=items, included_map=included, excluded_map={},
        text_rows_by_file_id=rows, preserve_existing_on_failure=True, output_dir=str(tmp_path),
    )
    assert "file" not in included and "file" not in rows
    assert (tmp_path / items[0]["backup_doc_json"]).is_file()
    assert stats["failed"] == 1
    assert items[0]["retained_existing"] is True


def test_audit_only_selects_missing_or_partial_documents(tmp_path):
    c = config(tmp_path)
    files = {key: {"file_id": key, "employee": "Test"} for key in ("good", "partial", "missing")}
    write_json(str(c.paths.scan_included_index), {"root_id": "root", "files": files})
    write_json(str(c.paths.documents_included_index), {"files": {
        key: {"outputs": {"doc_json": f"docs/{key}.json"}} for key in ("good", "partial")
    }})
    for key in ("good", "partial"):
        errors = [{"page_no": 2, "error": "ocr_timeout"}] if key == "partial" else []
        write_json(str(c.paths.documents_dir / f"docs/{key}.json"),
                   {"extraction": {"page_errors": errors}, "document": {"full_text": "usable"}})
    audit = document_audit(c)
    assert audit["file_ids"] == ["partial", "missing"]


def test_fresh_filter_is_skipped_but_modified_input_triggers_update(tmp_path):
    c = config(tmp_path)
    c.paths.ensure_stage_dirs()
    c.paths.events_csv.write_text("input", encoding="utf-8")
    c.paths.cleaned_events_csv.write_text("clean", encoding="utf-8")
    c.paths.removed_midnight_csv.write_text("removed", encoding="utf-8")
    write_json(str(c.paths.filter_report), {"stats": {}, "inputs": {}})
    initial = stage_status(c, "filter_midnight", {}, {})
    assert initial["run"] is False
    saved = {"signature": initial["signature"], "outputs": initial["outputs"]}
    c.paths.events_csv.write_text("changed input", encoding="utf-8")
    os.utime(c.paths.events_csv, ns=(c.paths.events_csv.stat().st_atime_ns,
                                    c.paths.filter_report.stat().st_mtime_ns + 1_000_000))
    assert stage_status(c, "filter_midnight", {}, saved)["run"] is True


def test_failed_count_regeneration_restores_previous_generation(tmp_path):
    c = config(tmp_path)
    c.paths.ensure_stage_dirs()
    pair = c.paths.shifts_dir / "Test.pairs.csv"
    pair.write_text("previous pairs", encoding="utf-8")
    write_json(str(c.paths.pairing_report), {"previous": True})
    with pytest.raises(RuntimeError):
        with replace_stage(c, "pair_events"):
            assert not pair.exists()
            pair.write_text("incomplete pairs", encoding="utf-8")
            raise RuntimeError("failed")
    assert pair.read_text() == "previous pairs"
    assert '"previous": true' in c.paths.pairing_report.read_text()


def test_real_selected_reextraction_preserves_other_canonical_documents(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace
    from core.documents import task_runtime
    from core.documents.runtime import run_extraction
    from core.pipeline.fingerprints import file_digest
    from tests.test_document_native import native_pdf

    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    source = tmp_path / "native.pdf"
    source.write_bytes(native_pdf())
    index = tmp_path / "scan.json"
    MapIndex.generate_index("root", 1, {
        key: {"employee": "Test", "file_id": key, "file_name": f"{key}.pdf",
              "local": True, "drive_path": str(source)} for key in ("local::a", "local::b")
    }).save_index(str(index))
    options = ExtractDocumentsFromIndexOptions(
        out=str(tmp_path / "documents"), index=str(index), included="included.json",
        excluded="excluded.json", extract_workers=2,
    )
    initial = run_extraction(options, auto_load_creds=False, return_report=True)
    other = next(item for item in initial["items"] if item["file_id"] == "local::b")
    path = Path(options.out) / other["doc_json"]
    before = file_digest(path)
    selective = run_extraction(replace(options, file_ids=("local::a",),
                                        reprocess_included=True),
                               auto_load_creds=False, return_report=True)
    assert selective["stats"]["queued"] == 1
    assert file_digest(path) == before
    included = MapIndex.load_index(str(Path(options.out) / "included.json"), strict=True)
    assert set(included.files) == {"local::a", "local::b"}
