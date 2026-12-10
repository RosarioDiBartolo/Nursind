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



def test_semantic_selection_supports_aliases_ranges_and_skips():
    assert select_pipeline_steps(steps=["all"], start="events", end="summary",
                                 skip=["filter_effective,pairing"], semantic=True) == [
        "parse_documents", "merge_integrations", "enrich_shifts", "summarize_shifts"]
    assert select_pipeline_steps(steps=["summary,scan", "extract_events"], semantic=True) == [
        "scan", "parse_documents", "summarize_shifts"]
    with pytest.raises(ConfigurationError, match="Unknown pipeline step"):
        select_pipeline_steps(steps=["merge_integrations"])


def test_shared_shift_options_keep_configuration_and_explicit_paths(tmp_path):
    from types import SimpleNamespace
    from core.pipeline.steps import build_pair_options, build_enrichment_options, build_summary_options
    settings = {"pair_events": {"max_gap_hours": 12, "keep_inferred_column": True},
                "enrich_shifts": {"min_hours": 7, "include_holidays": False},
                "summarize_shifts": {"format": "json", "year_start": 2020, "year_end": 2025, "min_hours": 7}}
    config = SimpleNamespace(step=lambda name: settings[name])
    filtered = tmp_path / "filtered"
    shifts = tmp_path / "shifts"
    enrichment = tmp_path / "enrichment"
    report = tmp_path / "report.json"
    pair = build_pair_options(config, True, input_dir=filtered, output_dir=shifts, report_json=report)
    assert (pair.input_dir, pair.output_dir, pair.max_gap_hours, pair.keep_inferred_column, pair.verbose) == (str(filtered), str(shifts), 12, True, True)
    enrich = build_enrichment_options(config, False, input_dir=shifts, output_dir=enrichment, report_json=report)
    assert (enrich.min_hours, enrich.include_holidays, enrich.input_dir) == (7, False, str(shifts))
    summary = build_summary_options(config, False, enriched_dir=enrichment, output_path=tmp_path / "summary.csv", report_json=report)
    assert (summary.out, summary.output_format, summary.year_start, summary.year_end, summary.min_hours) == (str(tmp_path / "summary.json"), "json", 2020, 2025, 7)
