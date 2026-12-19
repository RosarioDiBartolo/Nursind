"""Workspace IDs use the existing relative artifact paths of declared lots."""
from pathlib import Path

from core.run_manifest import discover


def discover_lots(runs, block=None):
    root = Path(runs).resolve()
    scope = (root / block).resolve() if block else root
    if not scope.is_relative_to(root):
        raise ValueError('Invalid block scope')
    if not scope.is_dir():
        return {}
    return {path.relative_to(root).as_posix(): path
            for path in discover(scope, detached=True).values()}
