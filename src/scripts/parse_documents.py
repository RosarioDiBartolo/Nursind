"""Interpret extracted documents and publish the canonical semantic generation."""
from _bootstrap import bootstrap
bootstrap()
from _common import run_script
from core.semantic.pipeline import run_parse

if __name__ == '__main__':
    raise SystemExit(run_script(__doc__,run_parse))
