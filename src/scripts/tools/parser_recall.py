from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from _common import run_script
from core.tools.parser_recall.options import ParserRecallAuditOptions
from core.tools.parser_recall.service import run_from_options


def main() -> int:
    return run_script('parser_recall', lambda config, verbose: run_from_options(ParserRecallAuditOptions(root_dir=str(config.paths.pipeline_root), report_json="parser_recall_audit.report.json", suspicious_csv="suspicious_pages.csv")))


if __name__ == "__main__":
    raise SystemExit(main())
