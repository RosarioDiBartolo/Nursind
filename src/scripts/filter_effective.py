"""Filter midnight punches from the effective semantic generation."""
from _bootstrap import bootstrap
bootstrap()
from core.semantic.cli import artifact_command
from core.semantic.downstream import filter_effective

if __name__ == "__main__":
    artifact_command(__doc__, filter_effective)
