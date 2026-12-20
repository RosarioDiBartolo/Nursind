"""Create reproducible local benchmark datasets, run and compare experiments."""
import argparse
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.documents.ocr_options import OcrOptions
from core.drive.io_json import load_json
from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_json_option, print_result
from core.tools.benchmark_dataset import sample, ERRORS
from core.tools.benchmark_orientation import orientation, outcome
from core.tools.benchmark_experiment import COMPONENTS, experiment
from core.tools.benchmark_comparison import compare

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,default=Path('benchmarks'),help='Local benchmark storage outside runs')
    ops = parser.add_subparsers(dest='action',required=True)
    creation=ops.add_parser('sample')
    creation.add_argument('--run',nargs='+',type=Path,required=True)
    creation.add_argument('--name',required=True)
    size=creation.add_mutually_exclusive_group(required=True)
    size.add_argument('--pages',type=int)
    size.add_argument('--documents',type=int)
    creation.add_argument('--strategy',choices=('random','stratified','targeted'),default='stratified')
    creation.add_argument('--seed',type=int,default=42)
    for field in ('lot','state','parser','kind','gap-type','method'):
        creation.add_argument('--'+field,nargs='+',default=[])
    creation.add_argument('--pdf',action='store_true',help='Freeze exact source PDFs as well as existing layouts')
    creation.add_argument('--allow-download',action='store_true',help='Permit Drive download for missing frozen PDFs')
    execution=ops.add_parser('run')
    execution.add_argument('--dataset',required=True)
    execution.add_argument('--name',required=True)
    execution.add_argument('--component',choices=COMPONENTS,required=True)
    execution.add_argument('--ocr-config',type=Path,help='JSON object with OCR options')
    execution.add_argument('--engine',choices=('rapidocr','tesseract'))
    execution.add_argument('--no-preprocessing',action='store_true')
    execution.add_argument('--threads',type=int,help='ONNX intra-op threads per OCR process')
    execution.add_argument('--inter-op-threads',type=int,help='ONNX inter-op threads per OCR process')
    execution.add_argument('--dpi',type=int)
    execution.add_argument('--timeout-seconds',type=float)
    execution.add_argument('--png-compression',type=int,help='Lossless PNG transport compression (0-9)')
    execution.add_argument('--orientation-strategy',choices=('legacy','adaptive'))
    execution.add_argument('--region-strategy',choices=('legacy','adaptive'))
    execution.add_argument('--workers',type=int,default=1,help='Shared extraction CPU processes')
    execution.add_argument('--page-batch-size',type=int,default=16)
    execution.add_argument('--page-parallel-threshold',type=int,default=32)
    comparison=ops.add_parser('compare')
    comparison.add_argument('--dataset',required=True)
    comparison.add_argument('--baseline',required=True)
    comparison.add_argument('--candidate',required=True)
    diagnostic = ops.add_parser("orientation")
    diagnostic.add_argument("--manifest", type=Path, required=True)
    diagnostic.add_argument("--name", required=True)
    diagnostic.add_argument("--automatic-only", action="store_true",
                            help="Repeat only legacy and adaptive on the same frozen page")
    for cmd in (creation,execution,comparison,diagnostic):
        add_json_option(cmd)
        cmd.add_argument('--verbose',action='store_true')
    args=parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.action == "orientation":
            result = orientation(args.root, args.name, args.manifest, automatic_only=args.automatic_only)
        elif args.action=='sample':
            if args.allow_download and not args.pdf:
                parser.error('--allow-download requires --pdf')
            result=sample(args.root,args.name,args.run,count=args.pages if args.pages is not None else args.documents,
                          unit='pages' if args.pages is not None else 'documents',strategy=args.strategy,seed=args.seed,
                          lots=args.lot,states=args.state,parsers=args.parser,kinds=args.kind,gap_types=args.gap_type,
                          methods=args.method,with_pdf=args.pdf,
                          offline=not args.allow_download)
        elif args.action=='run':
            overrides = {name:getattr(args,name) for name in ('threads','inter_op_threads','dpi','timeout_seconds','png_compression','orientation_strategy','region_strategy') if getattr(args,name) is not None}
            if args.component=='parser' and (args.ocr_config or args.engine or args.no_preprocessing or overrides or args.workers != 1 or args.page_batch_size != 16 or args.page_parallel_threshold != 32):
                parser.error('OCR options cannot affect a parser-only experiment')
            config=dict(enabled=True,fallback=False)
            if args.ocr_config:
                config.update(load_json(str(args.ocr_config)))
            if args.engine:
                config['engine']=args.engine
            config.update(overrides)
            if args.no_preprocessing:
                config.update(auto_orient=False,deskew=False,preprocess=False,region_ocr=False)
            result=experiment(args.root,args.dataset,args.name,args.component,options=OcrOptions(**config),workers=args.workers,
                              batch_size=args.page_batch_size,threshold=args.page_parallel_threshold)
        else:
            result=compare(args.root,args.dataset,args.baseline,args.candidate)
    except ERRORS as exc:
        logger.error('Benchmark failed: %s (%s)',type(exc).__name__,str(exc) if isinstance(exc,ValueError) else 'see previous progress')
        print_result(dict(status='failed',error=type(exc).__name__),'Benchmark failed',full_json=args.json)
        return 1
    summary=outcome(result) if args.action=="orientation" else ' | '.join(f'{k}={v}' for k,v in result.items())
    print_result(result,summary,full_json=args.json)
    return 0 if result['status']=='success' else 2 if result['status']=='partial' else 1


if __name__=='__main__':
    raise SystemExit(main())
