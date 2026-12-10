"""Run v2 stages without changing the existing v1 pipeline or supervisor."""
from _bootstrap import bootstrap
bootstrap()
import argparse
from core.config import load_pipeline_config
from core.drive.logging_utils import setup_logging
from core.semantic.pipeline import run, STEPS

if __name__ == '__main__':
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--config',default='pipeline.json')
    cli.add_argument('--verbose',action='store_true')
    cli.add_argument('steps',nargs='*',help=', '.join(STEPS))
    args = cli.parse_args()
    setup_logging(args.verbose)
    run(load_pipeline_config(args.config),args.steps,args.verbose)
