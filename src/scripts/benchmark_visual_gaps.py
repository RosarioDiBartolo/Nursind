"""Shadow visual-gap benchmark, frozen B1/B2/B3 only."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.structural_gap_benchmark import run


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('dataset','b2','b3','out'): p.add_argument('--'+name,required=True,type=Path)
    p.add_argument('--targeted',type=Path,help='Existing B3 O7 oracle receipts only')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    args=p.parse_args();setup_logging(args.verbose)
    result=run(args.dataset,args.b2,args.b3,args.out,targeted=args.targeted)
    ready=sum(r['status']=='success' for r in result['cases'])
    print(json.dumps(result) if args.json else f"B4 {result['status']} | OCR-ready={ready}/{len(result['cases'])} | {args.out/'report.json'}")
    return 0 if result['status']=='success' else 2


if __name__=='__main__': raise SystemExit(main())
