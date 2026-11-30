"""Run only necessary Blocco 1 source-lot stages, retaining a persistent resume report."""

from _bootstrap import bootstrap

bootstrap()

import argparse
from core.drive.logging_utils import setup_logging
from core.pipeline.runner import STEP_ORDER
from core.tools.consegna.resume import resume_block


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocco", default="runs/Blocco 1")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--extract-workers", type=int)
    parser.add_argument("--through", choices=STEP_ORDER, default="summarize_shifts")
    args = parser.parse_args()
    if args.extract_workers is not None and args.extract_workers < 1:
        parser.error("--extract-workers must be positive")
    setup_logging(False)
    try:
        report = resume_block(args.blocco, plan_only=args.plan_only,
                              extract_workers=args.extract_workers, through=args.through)
    except KeyboardInterrupt:
        return 130
    return 1 if report["status"] == "interrupted" else int(any(
        item["status"] == "failed" for item in report["lots"]))


if __name__ == "__main__":
    raise SystemExit(main())
