"""Extract canonical document artifacts from the scan index."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import stage_command

if __name__ == '__main__':
    raise SystemExit(stage_command(__doc__, 'extract_documents'))
