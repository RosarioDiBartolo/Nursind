from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from _common import run_script
from core.tools.missing_report.options import TimbratureMissingReportOptions
from core.tools.missing_report.service import run_from_options


def main() -> int:
    return run_script('missing_timbrature', lambda config, verbose: run_from_options(TimbratureMissingReportOptions(pipeline_dir=str(config.paths.pipeline_root))))


if __name__ == "__main__":
    raise SystemExit(main())
