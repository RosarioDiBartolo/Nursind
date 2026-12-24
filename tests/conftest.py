from __future__ import annotations

import csv
from pathlib import Path

import pytest


@pytest.fixture
def write_csv():
    def _write(path: Path, rows: list[dict[str, object]]) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        columns = list(rows[0]) if rows else []
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
        return path

    return _write


def declare_block(block, steps=None):
    import json
    block.mkdir(parents=True, exist_ok=True)
    (block / 'manifest.json').write_text(json.dumps({'type': 'block', 'name': block.name}))
    config = block / 'config.json'
    if not config.exists() or steps is not None:
        config.write_text(json.dumps({'steps': steps or {}}))


def declare_lot(block, lot, root_id='test', **meta):
    import json
    declare_block(block)
    folder = block / lot
    folder.mkdir(parents=True, exist_ok=True)
    (folder / 'manifest.json').write_text(json.dumps({'type': 'lot', 'name': folder.name,
                                                     'drive_root_id': root_id, **meta}))
    return folder / 'artifacts'


def detached_fixture_catalog(runs):
    """Explicit roots for legacy artifact-unit tests; never production discovery."""
    from api.inspector import Catalog
    from core.workspace.discovery import discover_lots
    return Catalog(runs,fixture_roots=discover_lots(runs))
