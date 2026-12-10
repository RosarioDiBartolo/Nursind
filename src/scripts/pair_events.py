"""Pair effective filtered events into shifts."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import stage_command

if __name__ == '__main__':
    raise SystemExit(stage_command(__doc__, 'pair_events'))
