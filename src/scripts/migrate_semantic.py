"""Convert existing event artifacts without re-running parser or OCR."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import lot_command
from core.semantic.parsing import publish_parsed

if __name__ == "__main__":
    raise SystemExit(lot_command(__doc__, publish_parsed))
