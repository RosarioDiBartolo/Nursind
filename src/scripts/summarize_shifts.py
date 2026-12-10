"""Aggregate enriched semantic shifts into yearly summaries."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import stage_command

if __name__ == '__main__':
    raise SystemExit(stage_command(__doc__, 'summarize_shifts'))
