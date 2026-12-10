from __future__ import annotations

import subprocess
import sys
from pathlib import Path


def test_primary_scripts_expose_run_scope() -> None:
    root = Path(__file__).resolve().parents[1]
    scripts = (
        "scan.py", "extract_documents.py", "parse_documents.py",
        "merge_integrations.py", "filter_events.py", "pair_events.py",
        "enrich_shifts.py", "summarize_shifts.py", "run_pipeline.py",
    )
    for script in scripts:
        result = subprocess.run(
            [sys.executable, str(root / "src" / "scripts" / script), "--help"],
            cwd=root, capture_output=True, text=True, check=False,
        )
        assert result.returncode == 0, result.stderr
        assert "--run" in result.stdout
        assert "--lot" in result.stdout


def test_legacy_scripts_expose_explicit_config_scope() -> None:
    root = Path(__file__).resolve().parents[1]
    for script in ("extract_events.py", "filter_midnight.py", "run_pipeline.py"):
        result = subprocess.run(
            [sys.executable, str(root / "src" / "scripts" / script), "--help"],
            cwd=root, capture_output=True, text=True, check=False,
        )
        assert result.returncode == 0, result.stderr
        assert "--config" in result.stdout
