"""Five-arm OpenCV before OCR benchmark, exact prior sealed A cohort."""
from pathlib import Path
import argparse,json
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.punch_coverage.benchmarks.opencv_ocr_benchmark import prepare,run


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'))
    p.add_argument('--pilot',type=Path,required=True)
    p.add_argument('--cached',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--verbose',action='store_true');p.add_argument('--json',action='store_true')
    sub=p.add_subparsers(dest='command',required=True)
    sub.add_parser('prepare')
    r=sub.add_parser('run');r.add_argument('--max-pages',type=int)
    a=p.parse_args();setup_logging(verbose=a.verbose)
    if a.command=='prepare':
        v=prepare(a.workspace.resolve(),a.pilot,a.cached,a.out)
        print(json.dumps(v,ensure_ascii=False) if a.json else f"Frozen {len(v['sources'])} cases | {a.out/'plan.json'}");return 0
    if a.max_pages is not None and a.max_pages<=0:p.error('--max-pages must be positive')
    v=run(a.workspace.resolve(),a.pilot,a.cached,a.out,a.max_pages)
    print(json.dumps(v,ensure_ascii=False) if a.json else f"{v['status']} {v['pages']}/{v['expected']} | {v['counts']} | {a.out/'summaries'}")
    return int(v['status']!='COMPLETE')


if __name__=='__main__':raise SystemExit(main())
