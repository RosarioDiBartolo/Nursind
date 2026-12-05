from pathlib import Path
from types import SimpleNamespace
from core.events.extraction.page_checkpoint import PageCheckpoint
from core.events.extraction.parser_comparison import choose_page_parser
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


def test_parser_comparison_never_merges_alternative_events():
    def parser(name, score):
        return SimpleNamespace(parser_id=name, priority=10, score_document=lambda _: score)
    def row(time):
        return SimpleNamespace(line=SimpleNamespace(line_id="r", line_no=1), printed_date=None,
                               events=[SimpleNamespace(day=1, day_offset=0, event_kind="E", event_time_hhmm=time)])
    a, b = parser("a", 100), parser("b", 50)
    first, second = [row("08:00")], [row("09:00")]
    chosen, rows, diagnostic = choose_page_parser({}, None, "", 1, a, first,
        {"a": (a, {1: first}, None), "b": (b, {1: second}, None)})
    assert chosen is a and rows == first
    assert diagnostic["disagreement"]
    assert diagnostic["differences"][0]["only_alternative"][0][-1] == "09:00"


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
