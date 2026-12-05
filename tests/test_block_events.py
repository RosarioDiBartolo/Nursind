import json
from pathlib import Path
from types import SimpleNamespace

from core.config import PipelineConfig
from core.events.extraction.service import process_many_text_rows
from core.events.extraction.versioning import current_parser
from core.pipeline import block_events
from tests.extract_events_manifest_fixtures import build_manifest_row, write_manifest_csv


def test_lot_plan_uses_content_version_and_config(tmp_path):
    config = PipelineConfig(tmp_path / "pipeline.json", tmp_path, "lot",
                            tmp_path / "artifacts", "root")
    paths = config.paths
    row = build_manifest_row(paths.documents_dir, employee="Test", employee_id="emp",
                             file_id="sample", file_name="giugno23.pdf",
                             full_text="Riepilogo presenze/assenze - giugno 2023\n01 gi E 08:00 U 14:00")
    write_manifest_csv(paths.documents_dir / "Test.csv", [row])
    current = current_parser()
    assert block_events.lot_plan(config, current)[0] == "missing_or_legacy_outputs"
    report = process_many_text_rows([row], input_dir=str(paths.documents_dir),
                                    output_dir=str(paths.events_dir))
    paths.events_report.write_text(json.dumps(report), encoding="utf-8")
    reason, manifest = block_events.lot_plan(config, current)
    assert reason == "up_to_date"
    assert manifest["input_fingerprint"] == block_events.input_fingerprint(config)
    assert block_events.lot_plan(config, current, force=True)[0] == "forced"
    assert block_events.lot_plan(config, {**current, "code_fingerprint": "changed"})[0] == "parser_or_config_changed"
    path = paths.documents_dir / row["doc_json"]
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["document"]["full_text"] += "\nchanged"
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert block_events.lot_plan(config, current)[0] == "inputs_changed"


def test_event_only_dry_run_and_continues_missing_lots(tmp_path, monkeypatch):
    (tmp_path / "indice.json").write_text(json.dumps({"runs": [
        {"folder": "A", "config": "A.json", "artifacts": "A"},
        {"folder": "B", "config": "B.json", "artifacts": "B"},
    ]}))
    def load(path):
        return SimpleNamespace(paths=SimpleNamespace(pipeline_root=tmp_path / path.stem), step=lambda _: {})
    monkeypatch.setattr(block_events, "load_pipeline_config", load)
    def plan(config, *args, **kwargs):
        if config.paths.pipeline_root.name == "A":
            raise FileNotFoundError("missing documents")
        return "up_to_date", {"status": "complete", "stats": {"pages_total": 3}}
    monkeypatch.setattr(block_events, "lot_plan", plan)
    result = block_events.run_block_events(tmp_path, dry_run=True)
    assert result["status"] == "failed"
    assert [x["status"] for x in result["lots"]] == ["failed", "up_to_date"]
    assert result["summary"]["totals"]["pages_total"] == 3
    assert (tmp_path / "Supervisione/events-plan.json").is_file()
