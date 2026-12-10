from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping

from core.config import PipelineConfig
from core.errors import ConfigurationError
from core.pipeline.steps import STEP_ACTIONS, PipelineStepAction

log = logging.getLogger(__name__)

STEP_ORDER: tuple[str, ...] = (
    "scan",
    "extract_documents",
    "extract_events",
    "filter_midnight",
    "pair_events",
    "enrich_shifts",
    "summarize_shifts",
)

SEMANTIC_STEP_ORDER = ("scan", "extract_documents", "parse_documents", "merge_integrations",
                       "filter_midnight", "pair_events", "enrich_shifts", "summarize_shifts")

STEP_ALIASES: dict[str, str] = {
    "all": "all",
    "documents": "extract_documents",
    "events": "extract_events",
    "filter": "filter_midnight",
    "pairing": "pair_events",
    "enrichment": "enrich_shifts",
    "summary": "summarize_shifts",
}


def normalize_step_name(name: str, *, semantic: bool = False) -> str:
    normalized = name.strip().lower().replace("-", "_")
    normalized = STEP_ALIASES.get(normalized, normalized)
    order = SEMANTIC_STEP_ORDER if semantic else STEP_ORDER
    if semantic:
        normalized = {"extract_events": "parse_documents", "filter_effective": "filter_midnight"}.get(normalized, normalized)
    if normalized == "all" or normalized in order:
        return normalized
    valid = ", ".join(order)
    raise ConfigurationError(f"Unknown pipeline step '{name}'. Valid steps: {valid}")


def _normalized_steps(values: Iterable[str] | None, *, semantic: bool = False) -> list[str]:
    if values is None:
        return []
    steps: list[str] = []
    for value in values:
        for item in value.split(","):
            item = item.strip()
            if item:
                steps.append(normalize_step_name(item, semantic=semantic))
    return steps


def select_pipeline_steps(
    *,
    steps: Iterable[str] | None = None,
    start: str | None = None,
    end: str | None = None,
    skip: Iterable[str] | None = None,
    semantic: bool = False,
) -> list[str]:
    order = SEMANTIC_STEP_ORDER if semantic else STEP_ORDER
    selected = _normalized_steps(steps, semantic=semantic)
    skipped = set(_normalized_steps(skip, semantic=semantic))

    if not selected or "all" in selected:
        selected = list(order)
    else:
        wanted = set(selected)
        selected = [name for name in order if name in wanted]

    if start:
        start_name = normalize_step_name(start, semantic=semantic)
        if start_name == "all":
            raise ConfigurationError("--from cannot be 'all'")
        selected = [name for name in selected if order.index(name) >= order.index(start_name)]

    if end:
        end_name = normalize_step_name(end, semantic=semantic)
        if end_name == "all":
            raise ConfigurationError("--through cannot be 'all'")
        selected = [name for name in selected if order.index(name) <= order.index(end_name)]

    return [name for name in selected if name not in skipped]


def run_pipeline_steps(
    config: PipelineConfig,
    *,
    steps: Iterable[str] | None = None,
    start: str | None = None,
    end: str | None = None,
    skip: Iterable[str] | None = None,
    verbose: bool = False,
    actions: Mapping[str, PipelineStepAction] | None = None,
) -> list[str]:
    selected = select_pipeline_steps(steps=steps, start=start, end=end, skip=skip)
    step_actions = actions or STEP_ACTIONS

    for name in selected:
        action = step_actions.get(name)
        if action is None:
            raise ConfigurationError(f"No runner registered for pipeline step '{name}'")
        log.info("Running pipeline step: %s", name)
        action(config, verbose)

    return selected

