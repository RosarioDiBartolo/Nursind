"""Publish the effective documents from parsed documents and accepted integrations."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import lot_command
from core.semantic.merge import merge_integrations

if __name__ == "__main__":
    raise SystemExit(lot_command(__doc__, merge_integrations))
