"""Interpret extracted documents and publish the canonical semantic generation."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import lot_command
from core.semantic.pipeline import run_parse

if __name__ == '__main__':
    raise SystemExit(lot_command(__doc__, run_parse, configured=True))
