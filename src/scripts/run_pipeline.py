 

import argparse
from dataclasses import replace
import logging
import sys

from _bootstrap import bootstrap

bootstrap()

from core.config import load_pipeline_config
from core.drive.logging_utils import setup_logging
from core.pipeline.runner import STEP_ORDER, run_pipeline_steps, select_pipeline_steps


def parse_args(*, default_semantic: bool = False) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run selected pipeline steps in canonical dependency order."
    )
    parser.add_argument("steps", nargs="*", help="Step names or aliases to run")
    parser.add_argument("--steps", dest="steps_csv", help="Comma-separated step names to run")
    parser.add_argument("--from", dest="start", help="Start from this step")
    parser.add_argument("--through", dest="end", help="Stop after this step")
    parser.add_argument("--skip", action="append", default=[], help="Step name or comma list to skip")
    parser.add_argument("--semantic-v2", action="store_true", default=default_semantic,
                        help="Use semantic parsing, integration merge and effective events")
    parser.add_argument("--config", default="pipeline.json", help="Pipeline JSON configuration")
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--only-incomplete-pages", action="store_true", help="Selective Extract Events on unchanged inputs")
    parser.epilog = "Canonical order: " + ", ".join(STEP_ORDER) + ". Block step: crea_consegna --blocco PATH"
    return parser.parse_args()


def main(*, default_semantic: bool = False) -> int:
    if sys.argv[1:2] == ["crea_consegna"]:
        from crea_consegna import main as deliver_block

        deliver_block(sys.argv[2:])
        return 0
    args = parse_args(default_semantic=default_semantic)
    setup_logging(args.verbose)
    selected = list(args.steps)
    if args.steps_csv:
        selected.append(args.steps_csv)

    try:
        config = load_pipeline_config(args.config)
        if args.only_incomplete_pages:
            if select_pipeline_steps(steps=selected, start=args.start, end=args.end, skip=args.skip, semantic=args.semantic_v2) != (["parse_documents"] if args.semantic_v2 else ["extract_events"]):
                raise ValueError("--only-incomplete-pages requires Extract Events as the only step")
            config = replace(config, steps={**config.steps, "extract_events": {
                **config.step("extract_events"), "only_incomplete_pages": True}})
        if args.semantic_v2:
            from core.semantic.pipeline import run as runner
        else:
            runner = run_pipeline_steps
        ran = runner(
            config,
            steps=selected,
            start=args.start,
            end=args.end,
            skip=args.skip,
            verbose=bool(args.verbose),
        )
    except Exception as exc:
        logging.getLogger(__name__).error("%s", exc)
        return 1

    logging.getLogger(__name__).info("Pipeline runner complete: %s", ", ".join(ran) or "no steps")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
