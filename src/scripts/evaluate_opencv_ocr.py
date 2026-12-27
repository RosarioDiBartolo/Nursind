"""Score frozen OpenCV/OCR benchmark predictions; no gold used before freeze."""
import argparse,json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.punch_coverage.benchmarks.opencv_ocr_eval import evaluate


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--benchmark',type=Path,required=True)
    p.add_argument('--gold',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--verbose',action='store_true');p.add_argument('--json',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose)
    r=evaluate(a.benchmark,a.gold,a.out)
    print(json.dumps(r,ensure_ascii=False) if a.json else f"Evaluated {len(r['rows'])} sealed cases | {a.out}")
    return 0


if __name__=='__main__':raise SystemExit(main())
