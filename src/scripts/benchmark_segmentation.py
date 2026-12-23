"""Benchmark structural segmentation on frozen B1 raster dataset, without OCR."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.structural_segmentation_benchmark import run


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    p.add_argument('--resume',action='store_true');p.add_argument('--iou',type=float,default=.5)
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    args=p.parse_args();setup_logging(args.verbose)
    result=run(args.dataset,args.out,resume=args.resume,threshold=args.iou)
    count=sum(row['status']=='success' for row in result['rows'])
    print(json.dumps(result) if args.json else f"B2 {result['status']} | {count}/{len(result['rows'])} | {args.out/'report.json'}")
    return 0 if result['status']=='success' else 2


if __name__=='__main__': raise SystemExit(main())
