from __future__ import annotations

import json
from pathlib import Path

import pytest

import core.config
from core.config import load_pipeline_config
from core.errors import ConfigurationError


def test_relative_output_belongs_to_config_folder_independent_of_cwd(tmp_path, monkeypatch):
    job = tmp_path / "runs" / "Pisa"
    job.mkdir(parents=True)
    config_path = job / "pipeline.json"
    config_path.write_text(json.dumps({
        "pipeline": {"name": "display only", "base_output_dir": "artifacts"},
        "drive": {"root_id": "drive-root"}, "steps": {"scan": {"workers": 3}},
    }), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    relative = load_pipeline_config(Path("runs") / "Pisa" / "pipeline.json")
    monkeypatch.chdir(job)
    absolute = load_pipeline_config(config_path)
    assert relative.paths == absolute.paths
    assert relative.config_path == config_path
    assert relative.repository_root == Path(core.config.__file__).resolve().parents[2]
    assert relative.base_output_dir == job / "artifacts"
    assert relative.paths.scan_included_index == job / "artifacts/scan/included.index.json"
    assert relative.step("scan") == {"workers": 3}


def test_pipeline_name_never_changes_output_paths(tmp_path):
    path = tmp_path / "pipeline.json"
    payload = {"pipeline": {"name": "first", "base_output_dir": "artifacts"},
               "drive": {"root_id": "drive-root", "folder_name": "Drive Folder"}}
    path.write_text(json.dumps(payload), encoding="utf-8")
    first = load_pipeline_config(path)
    payload["pipeline"]["name"] = "A different name / with characters"
    path.write_text(json.dumps(payload), encoding="utf-8")
    second = load_pipeline_config(path)
    assert first.name == "first"
    assert second.name == payload["pipeline"]["name"]
    assert first.paths == second.paths
    assert second.paths.pipeline_root == tmp_path / "artifacts"


def test_missing_name_needs_no_drive_access(tmp_path, monkeypatch):
    from core.drive import auth_service, drive_client

    def unexpected(*args, **kwargs):
        pytest.fail("Loading a config must not require Drive access")

    monkeypatch.setattr(auth_service, "load_creds", unexpected)
    monkeypatch.setattr(drive_client, "get_drive_service", unexpected)
    path = tmp_path / "custom-config.json"
    path.write_text(json.dumps({"drive": {"root_id": "drive-root"}}), encoding="utf-8")
    config = load_pipeline_config(path)
    assert config.name == tmp_path.name
    assert config.paths.pipeline_root == tmp_path / "output"


def test_local_drive_folder_name_is_only_a_display_fallback(tmp_path):
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps({"drive": {"root_id": "drive-root", "folder_name": "Drive Folder"}}),
                    encoding="utf-8")
    config = load_pipeline_config(path)
    assert config.name == "Drive Folder"
    assert config.paths.pipeline_root == tmp_path / "output"


@pytest.mark.parametrize("base", ["artifacts", ".", "../shared"])
def test_config_outside_repository_supports_relative_output(tmp_path, base):
    folder = tmp_path / "standalone-job"
    folder.mkdir()
    path = folder / "settings.json"
    path.write_text(json.dumps({"pipeline": {"base_output_dir": base},
                               "drive": {"root_id": "x"}}), encoding="utf-8")
    config = load_pipeline_config(path)
    assert config.paths.pipeline_root == (folder / base).resolve()
    assert config.base_output_dir == config.paths.pipeline_root


def test_absolute_output_is_used_exactly_as_configured(tmp_path):
    folder = tmp_path / "job"
    folder.mkdir()
    destination = tmp_path / "results"
    path = folder / "pipeline.json"
    path.write_text(json.dumps({"pipeline": {"name": "ignored for paths",
                                            "base_output_dir": str(destination)},
                               "drive": {"root_id": "x"}}), encoding="utf-8")
    config = load_pipeline_config(path)
    assert config.paths.pipeline_root == destination
    assert config.paths.events_csv == destination / "events/events.csv"


def test_missing_config_reports_the_requested_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ConfigurationError, match="missing.json"):
        load_pipeline_config("missing.json")


def test_config_rejects_missing_required_values(tmp_path):
    path = tmp_path / "pipeline.json"
    path.write_text('{"pipeline": {}, "drive": {}}', encoding="utf-8")
    with pytest.raises(ConfigurationError, match="drive.root_id"):
        load_pipeline_config(path)


def test_paths_create_canonical_directories_next_to_config(tmp_path):
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps({"pipeline": {"base_output_dir": "artifacts"},
                               "drive": {"root_id": "x"}}), encoding="utf-8")
    paths = load_pipeline_config(path).paths
    paths.ensure_stage_dirs()
    assert paths.pipeline_root == tmp_path / "artifacts"
    assert {item.name for item in paths.pipeline_root.iterdir()} == {
        "scan", "documents", "events", "shifts", "enrichment", "aggregation",
    }


def test_self_contained_demo_writes_verified_results_in_config_directory(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from core.documents import task_runtime
    from core.pipeline.runner import run_pipeline_steps
    from core.tools.synthetic_run.fixtures import prepare_synthetic_run
    from core.tools.synthetic_run.verification import verify_synthetic_run

    # Exercise real extraction/parsing/counting; process startup is covered separately.
    monkeypatch.setattr(task_runtime, "ProcessPoolExecutor", ThreadPoolExecutor)
    config_path = prepare_synthetic_run(tmp_path, "portfolio-demo-config-layout")
    payload = json.loads(config_path.read_text(encoding="utf-8"))
    payload["pipeline"]["name"] = "Display label changed"
    config_path.write_text(json.dumps(payload), encoding="utf-8")
    config = load_pipeline_config(config_path)
    assert config.paths.pipeline_root == config_path.parent
    run_pipeline_steps(config, start="extract_documents")
    assert verify_synthetic_run(config)["passed"]
    assert config.paths.summary_csv.exists()
    assert not (config_path.parent / "Display label changed").exists()
