import json
from types import SimpleNamespace

from core.pipeline import supervisor
from core.pipeline.supervisor_checks import inspect_stage
from core.paths import build_pipeline_paths


def test_gate_checks_filter_multiset_not_only_counts(tmp_path):
    p = build_pipeline_paths(repository_root=tmp_path, output_dir_stem=tmp_path / "out")
    p.ensure_stage_dirs()
    p.events_csv.write_text("event_ts,event_time_hhmm\n2020-01-01 08:00:00,08:00\n")
    p.cleaned_events_csv.write_text("event_ts,event_time_hhmm\n2020-01-01 09:00:00,09:00\n")
    p.removed_midnight_csv.write_text("event_ts,event_time_hhmm\n")
    p.filter_report.write_text(
        json.dumps({"stats": {"rows_in": 1, "rows_out": 1, "rows_removed_midnight": 0}})
    )
    result = inspect_stage(SimpleNamespace(paths=p), "filter_midnight")
    assert "filter does not preserve the exact input multiset" in result["problems"]


def test_supervisor_stops_before_downstream_and_rechecks_on_resume(tmp_path, monkeypatch):
    block = tmp_path / "block"
    block.mkdir()
    (block / "indice.json").write_text(
        json.dumps(
            {"runs": [{"folder": "lot", "config": "pipeline.json", "artifacts": "artifacts"}]}
        )
    )
    config = SimpleNamespace(
        paths=SimpleNamespace(pipeline_root=block / "artifacts"), repository_root=tmp_path
    )
    monkeypatch.setattr(supervisor, "load_pipeline_config", lambda _: config)
    monkeypatch.setattr(
        supervisor,
        "stage_plan",
        lambda *args: {"run": False, "reason": "up_to_date", "signature": "a", "outputs": []},
    )
    checked = []

    def check(config, step):
        checked.append(step)
        return {"problems": ["bad page"] if step == "extract_events" else []}

    monkeypatch.setattr(supervisor, "inspect_stage", check)
    for _ in range(2):
        result = supervisor.supervise(block)
        assert result["status"] == "blocked"
        assert "filter_midnight" not in checked
    assert checked.count("extract_events") == 2
    assert json.loads((block / "Supervisione/report.json").read_text())["status"] == "blocked"


def test_isolated_zero_event_page_is_a_warning_not_a_block(tmp_path):
    import csv

    p = build_pipeline_paths(repository_root=tmp_path, output_dir_stem=tmp_path / "out")
    p.ensure_stage_dirs()
    p.documents_included_index.write_text(json.dumps({"files": {"id": {}}}))
    row = {
        "page_ref": "source#p1",
        "source_file_id": "id",
        "parse_error": "",
        "decision": "parsed",
        "relevant_for_coverage": "True",
        "events_extracted": "0",
        "rows_considered": "28",
    }
    with p.pages_csv.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    p.events_csv.write_text("source_file_id,event_ts\n")
    p.events_report.write_text(json.dumps({"stats": {"pages_total": 1, "events_extracted": 0}}))
    result = inspect_stage(SimpleNamespace(paths=p), "extract_events")
    assert result["problems"] == []
    assert result["warnings"]


def test_pipeline_document_selection_uses_existing_options(tmp_path):
    from core.config import PipelineConfig
    from core.pipeline.steps import build_extract_documents_options
    from core.documents.service import prepare_extraction_run
    from core.drive.index import MapIndex

    config = PipelineConfig(
        tmp_path / "pipeline.json",
        tmp_path,
        "Test",
        tmp_path / "artifacts",
        "root",
        {
            "extract_documents": {
                "task_engine": False,
                "file_ids": ["b"],
                "preserve_existing_on_failure": True,
            }
        },
    )
    MapIndex.generate_index(
        "root", 1, {k: {"employee": "Test", "file_id": k} for k in ("a", "b")}
    ).save_index(str(config.paths.scan_included_index))
    options = build_extract_documents_options(config, False)
    state = prepare_extraction_run(options)
    assert [d["file_id"] for d in state["docs"]] == ["b"]
    assert state["preserve_existing_on_failure"] is True


def test_failed_gate_persists_downstream_invalidation(tmp_path, monkeypatch):
    block = tmp_path / "block"
    block.mkdir()
    (block / "indice.json").write_text(
        json.dumps(
            {"runs": [{"folder": "lot", "config": "pipeline.json", "artifacts": "artifacts"}]}
        )
    )
    config = SimpleNamespace(
        paths=SimpleNamespace(pipeline_root=block / "artifacts"), repository_root=tmp_path
    )
    monkeypatch.setattr(supervisor, "load_pipeline_config", lambda _: config)
    monkeypatch.setattr(
        supervisor,
        "stage_plan",
        lambda *args: {"run": True, "reason": "missing_output", "signature": "a", "outputs": []},
    )
    monkeypatch.setattr(
        supervisor.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(returncode=0)
    )
    monkeypatch.setattr(
        supervisor, "inspect_stage", lambda *args: {"problems": ["incomplete scan"]}
    )
    assert supervisor.supervise(block)["status"] == "blocked"
    state = json.loads((block / "artifacts/.supervisor/state.json").read_text())
    assert state["scan"]["running"] is True
    assert state["extract_documents"]["invalidated"] is True
    assert state["filter_midnight"]["invalidated"] is True


def test_diagnostic_hold_prevents_any_step_from_starting(tmp_path, monkeypatch):
    block = tmp_path / "block"
    block.mkdir()
    (block / "indice.json").write_text(
        json.dumps(
            {"runs": [{"folder": "lot", "config": "pipeline.json", "artifacts": "artifacts"}]}
        )
    )
    config = SimpleNamespace(
        paths=SimpleNamespace(pipeline_root=block / "artifacts"), repository_root=tmp_path
    )
    monkeypatch.setattr(supervisor, "load_pipeline_config", lambda _: config)
    hold = block / "artifacts/.supervisor/hold.json"
    hold.parent.mkdir(parents=True)
    hold.write_text(json.dumps({"reason": "ambiguous movements"}))

    def unexpected(*args):
        raise AssertionError("A held lot must not start planning or execution")

    monkeypatch.setattr(supervisor, "stage_plan", unexpected)
    result = supervisor.supervise(block)
    assert result["status"] == "blocked"
    assert "ambiguous movements" in result["lots"][0]["error"]


def test_small_parsing_gaps_warn_but_widespread_loss_stops(tmp_path):
    import csv

    p = build_pipeline_paths(repository_root=tmp_path, output_dir_stem=tmp_path / "out")
    p.ensure_stage_dirs()
    p.documents_included_index.write_text(json.dumps({"files": {"id": {}}}))
    p.events_csv.write_text("source_file_id,event_ts\nid,2020-01-01 08:00:00\n")
    p.events_report.write_text(
        json.dumps(
            {
                "stats": {
                    "pages_total": 2,
                    "pages_relevant": 2,
                    "events_extracted": 1,
                    "rows_considered": 100,
                    "pages_error": 1,
                }
            }
        )
    )
    for count, critical in [(1, False), (20, True)]:
        records = [
            dict(
                source_file_id="id",
                parse_error=" | ".join(["unresolved"] * count),
                decision="error_unresolved_movements",
                relevant_for_coverage="True",
                events_extracted="1",
                rows_considered="50",
            ),
            dict(
                source_file_id="id",
                parse_error="",
                decision="parsed",
                relevant_for_coverage="True",
                events_extracted="0",
                rows_considered="50",
            ),
        ]
        with p.pages_csv.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(records[0]))
            writer.writeheader()
            writer.writerows(records)
        result = inspect_stage(SimpleNamespace(paths=p), "extract_events")
        assert bool(result["problems"]) is critical
        if not critical:
            assert result["warnings"]


def test_resume_after_pairing_preserves_pairs_and_finishes_summary(tmp_path, monkeypatch, write_csv):
    lot = tmp_path / "lot"
    lot.mkdir()
    (lot / "pipeline.json").write_text(json.dumps({
        "pipeline": {"base_output_dir": "artifacts"}, "drive": {"root_id": "root"},
    }))
    (tmp_path / "indice.json").write_text(json.dumps({"runs": [
        {"folder": "lot", "config": "lot/pipeline.json", "artifacts": "lot/artifacts"}
    ]}))
    config = supervisor.load_pipeline_config(lot / "pipeline.json")
    write_csv(config.paths.cleaned_events_csv, [
        {"event_kind": kind, "event_ts": f"2024-01-02 {hour}:00:00", "event_raw": kind,
         "source_employee": "Test", "source_file_id": "f", "source_file_name": "sample.pdf"}
        for kind, hour in [("E", "08"), ("U", "16")]
    ])
    # Start with completed ingestion and run the actual three derived stage CLIs.
    monkeypatch.setattr(supervisor, "STAGES", supervisor.STEP_ORDER[4:])
    launch = supervisor.subprocess.run
    attempts = []

    def interrupted_once(command, **kwargs):
        step = command[3]
        attempts.append(step)
        if step == "enrich_shifts" and attempts.count(step) == 1:
            raise KeyboardInterrupt
        return launch(command, **kwargs)

    monkeypatch.setattr(supervisor.subprocess, "run", interrupted_once)
    first = supervisor.supervise(tmp_path)
    assert first["status"] == "interrupted", first
    assert first["lots"][0]["interrupted_step"] == "enrich_shifts"
    assert supervisor.supervise(tmp_path)["status"] == "completed"
    assert config.paths.summary_csv.is_file()
    assert attempts == ["pair_events", "enrich_shifts", "enrich_shifts", "summarize_shifts"]
    assert supervisor.supervise(tmp_path)["status"] == "completed"
    assert len(attempts) == 4


def test_semantic_supervisor_uses_separate_state_and_canonical_order(tmp_path, monkeypatch):
    from core.semantic import supervision

    block = tmp_path / "block"
    block.mkdir()
    (block / "indice.json").write_text(json.dumps({"runs": [
        {"folder": "lot", "config": "pipeline.json", "artifacts": "artifacts"}]}))
    config = SimpleNamespace(paths=SimpleNamespace(pipeline_root=block / "artifacts"),
                             repository_root=tmp_path)
    monkeypatch.setattr(supervisor, "load_pipeline_config", lambda _: config)
    def plan(*args, **kwargs):
        return {"run": False, "reason": "up_to_date", "signature": "a", "outputs": []}
    monkeypatch.setattr(supervisor, "stage_plan", plan)
    monkeypatch.setattr(supervision, "semantic_stage_status", plan)
    checked = []
    def check(config, step, **kwargs):
        checked.append(step)
        return {"problems": [], "warnings": [], "issues": []}
    monkeypatch.setattr(supervisor, "inspect_stage", check)
    monkeypatch.setattr(supervision, "inspect_semantic_stage", check)
    result = supervisor.supervise(block, semantic=True, through="filter_midnight")
    assert result["status"] == "completed"
    assert checked == ["scan", "extract_documents", "parse_documents", "merge_integrations", "filter_midnight"]
    assert (block / "Supervisione semantica/report.json").is_file()
    assert (block / "artifacts/.supervisor-semantic/state.json").is_file()
    assert not (block / "artifacts/.supervisor/state.json").exists()
