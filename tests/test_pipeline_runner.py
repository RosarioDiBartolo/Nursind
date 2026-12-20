from __future__ import annotations

import pytest

from core.errors import ConfigurationError
from core.pipeline.runner import run_pipeline_steps, select_pipeline_steps


def test_select_pipeline_steps_preserves_canonical_order() -> None:
    assert select_pipeline_steps(steps=["summarize_shifts", "scan", "pair_events"]) == [
        "scan",
        "pair_events",
        "summarize_shifts",
    ]


def test_select_pipeline_steps_supports_aliases_ranges_and_skips() -> None:
    assert select_pipeline_steps(
        steps=["all"],
        start="events",
        end="summary",
        skip=["filter,pairing"],
    ) == ["extract_events", "enrich_shifts", "summarize_shifts"]


def test_select_pipeline_steps_rejects_unknown_names() -> None:
    with pytest.raises(ConfigurationError, match="Unknown pipeline step"):
        select_pipeline_steps(steps=["made_up"])


def test_run_pipeline_steps_calls_selected_actions_in_order() -> None:
    calls: list[tuple[str, bool]] = []
    actions = {
        name: (lambda _config, verbose, step=name: calls.append((step, verbose)))
        for name in ("scan", "pair_events", "summarize_shifts")
    }

    ran = run_pipeline_steps(
        object(),  # type: ignore[arg-type]
        steps=["summary", "scan", "pairing"],
        verbose=True,
        actions=actions,
    )

    assert ran == ["scan", "pair_events", "summarize_shifts"]
    assert calls == [
        ("scan", True),
        ("pair_events", True),
        ("summarize_shifts", True),
    ]


def test_migrated_runner_defaults_to_resume_and_stops_incomplete_lot(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS, ExecutionMode
    from core.semantic.pipeline import run
    config = SimpleNamespace(paths=SimpleNamespace(pipeline_root=tmp_path))
    calls = []

    def scan(config, verbose, *, mode):
        calls.append(mode)
        return {"status": "warning"}

    monkeypatch.setitem(CHECKPOINT_ACTIONS, "scan", scan)
    for mode in (None, ExecutionMode.VERIFY, ExecutionMode.REFRESH):
        result = run(config, ["scan", "extract_documents"], mode=mode)
        assert [x["step"] for x in result["outcomes"]] == ["scan"]
        assert result["outcomes"][0]["status"] == "warning"
    assert calls == [ExecutionMode.RESUME, ExecutionMode.VERIFY, ExecutionMode.REFRESH]

