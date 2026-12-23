"""Prepare and annotate a local structural benchmark dataset (no OCR)."""
import argparse,json,logging
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.structural_benchmark_dataset import prepare,verify
from core.tools.structural_benchmark_reference import append,verify_history


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true');sub=p.add_subparsers(dest='command',required=True)
    q=sub.add_parser('prepare');q.add_argument('candidates',type=Path);q.add_argument('--name',required=True);q.add_argument('--root',type=Path,default=Path('benchmarks'));q.add_argument('--dpi',type=int,default=150);q.add_argument('--quota',type=int,default=8)
    q=sub.add_parser('verify');q.add_argument('dataset',type=Path)
    q=sub.add_parser('annotate');q.add_argument('dataset',type=Path);q.add_argument('label',type=Path)
    args=p.parse_args(argv);setup_logging(args.verbose)
    if args.command=='prepare':
        value=prepare(args.root,args.name,json.loads(args.candidates.read_text(encoding='utf-8-sig')),dpi=args.dpi,quota=args.quota); output=args.root/args.name/'manifest.json'
    elif args.command=='verify':
        value=verify(args.dataset);value={**value,'reference_summary':verify_history(args.dataset,value)};output=args.dataset/'manifest.json'
        logging.getLogger(__name__).info('Structural benchmark | verified references | %s',value['reference_summary'])
    else:
        value=append(args.dataset,json.loads(args.label.read_text(encoding='utf-8-sig')));output=args.dataset/'references'/value['case_id']/f"{value['version']:04d}.json"
        logging.getLogger(__name__).info('Structural benchmark | annotation revision=%s | output=%s',value['version'],output)
    print(json.dumps(value,ensure_ascii=False) if args.json else f"{args.command}: {value.get('status','success')} | cases={len(value.get('cases',[]))} | {output}")
    return 2 if value.get('status')=='partial' else 0

if __name__=='__main__': raise SystemExit(main())
