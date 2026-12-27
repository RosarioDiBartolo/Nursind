"""Correct the isolated v1 comparison from exact OCR receipts; never run OCR."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.punch_coverage.benchmarks.cached_ocr_comparison import run_cached


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace', type=Path, default=Path('runs/.workspace.sqlite'))
    p.add_argument('--pilot', type=Path, required=True)
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--max-new', type=int)
    p.add_argument('--verbose', action='store_true')
    p.add_argument('--json', action='store_true')
    a = p.parse_args()
    if a.max_new is not None and a.max_new <= 0:
        p.error('--max-new must be positive')
    setup_logging(verbose=a.verbose)
    r = run_cached(a.workspace.resolve(), a.pilot, a.out, a.max_new)
    print(json.dumps(r, ensure_ascii=False) if a.json else
          f"Cached OCR comparison {r['status']} | {r['counts']} | 0 new OCR | {a.out / 'summaries'}")
    return int(r['status'] != 'COMPLETE')


if __name__ == '__main__':
    raise SystemExit(main())
