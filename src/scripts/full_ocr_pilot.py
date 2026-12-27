"""Bounded full-page local OCR pilot (read-only Workspace)."""
from _bootstrap import bootstrap
bootstrap()
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import main

if __name__ == '__main__':
    raise SystemExit(main())
