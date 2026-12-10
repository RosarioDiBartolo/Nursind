from pathlib import Path
from core.events.extraction.page_checkpoint import PageCheckpoint
from core.events.extraction.service import process_many_text_rows
from tests.extract_events_manifest_fixtures import build_manifest_row


def test_checkpoint_corruption_and_context_change(tmp_path):
    doc = {"document": {"full_text": "test"}}
    cp = PageCheckpoint(tmp_path, doc, {"employee": "A"}, Path("a.pdf"), 5)
    value = {"page": {"page_no": 1}}
    cp.save(1, value)
    assert cp.load(1) == value
    assert PageCheckpoint(tmp_path, doc, {"employee": "B"}, Path("a.pdf"), 5).load(1) is None
    (cp.root / "1.json").write_text("corrupt", encoding="utf-8")
    assert cp.load(1) is None


def test_repeated_event_run_reuses_page_and_preserves_outputs(tmp_path):
    input_dir = tmp_path / "input"
    output = tmp_path / "events"
    row = build_manifest_row(input_dir, employee="Test", employee_id="emp", file_id="sample",
                             file_name="giugno23.pdf", full_text="Riepilogo presenze/assenze - giugno 2023\n01 gi E 08:00 U 14:00")
    kwargs = {"input_dir": str(input_dir), "output_dir": str(output)}
    first = process_many_text_rows([row], **kwargs)
    assert first["stats"]["files_processed"] == 1
    expected = {key: Path(first["outputs"][key]).read_bytes() for key in ("events_csv", "pages_csv", "page_evidence")}
    second = process_many_text_rows([row], **kwargs)
    assert second["stats"]["pages_checkpoint_reused"] == 1
    assert all(Path(second["outputs"][key]).read_bytes() == value for key, value in expected.items())


def test_run_manifest_versions_and_history(tmp_path):
    import json
    from core.events.extraction.versioning import current_parser
    source = tmp_path / "input"
    output = tmp_path / "events"
    row = build_manifest_row(source, employee="Test", employee_id="emp", file_id="sample",
                             file_name="giugno23.pdf", full_text="Riepilogo presenze/assenze - giugno 2023\n01 gi E 08:00 U 14:00")
    kwargs = {"input_dir": str(source), "output_dir": str(output)}
    first = process_many_text_rows([row], **kwargs)
    manifest = json.loads(Path(first["outputs"]["run_manifest"]).read_text())
    assert manifest["code_fingerprint"] == current_parser()["code_fingerprint"]
    assert manifest["input_fingerprint"]
    second = process_many_text_rows([row], **kwargs)
    updated = json.loads(Path(second["outputs"]["run_manifest"]).read_text())
    assert manifest["run_id"] != updated["run_id"]
    assert manifest["parser_fingerprint"] == updated["parser_fingerprint"]
    assert manifest["input_fingerprint"] == updated["input_fingerprint"]
    assert (output / ".runs" / (manifest["run_id"] + ".json")).is_file()
    third = process_many_text_rows([row], max_unmatched_examples_per_file=2, **kwargs)
    changed = json.loads(Path(third["outputs"]["run_manifest"]).read_text())
    assert changed["parser_fingerprint"] != updated["parser_fingerprint"]
    assert third["stats"]["pages_checkpoint_reused"] == 0
