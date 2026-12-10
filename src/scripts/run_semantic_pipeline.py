"""Run semantic stages for the selected lots."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import lot_command
from core.semantic.pipeline import run, STEPS

if __name__ == '__main__':
    raise SystemExit(lot_command(__doc__, run, configured=True, steps=STEPS))
