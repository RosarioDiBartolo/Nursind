"""Benchmark structural crop OCR against the same frozen raster."""
import argparse,json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.structural_ocr_benchmark import run
from core.tools.structural_ocr_crops import STRATEGIES

def main(argv=None):
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('dataset',type=Path);p.add_argument('b2',type=Path);p.add_argument('output',type=Path);p.add_argument('--all',action='store_true');p.add_argument('--saved-pipeline',action='store_true');p.add_argument('--summary',action='store_true');p.add_argument('--targets',type=Path);p.add_argument('--strategy',nargs='+',choices=STRATEGIES);p.add_argument('--segmentation',default='S2_projection_components');p.add_argument('--max-calls',type=int,default=8);p.add_argument('--budget-seconds',type=float,default=45);p.add_argument('--resume',action='store_true');p.add_argument('--verbose',action='store_true');p.add_argument('--json',action='store_true');a=p.parse_args(argv);setup_logging(a.verbose)
 if a.targets:
  from core.tools.structural_ocr_targeted import run as target_run
  result=target_run(a.dataset,a.targets,a.output,resume=a.resume);print(json.dumps(result,ensure_ascii=False) if a.json else f"Targeted OCR | {result['summary']} | {a.output/'report.json'}");return 0
 if a.summary:
  from core.tools.structural_ocr_summary import summarize
  from core.tools.benchmark_storage import receipt,seal
  report=receipt(a.output/'report.json','nursind.structural.ocr.benchmark.v1');summary=seal(a.output/'summary.json',{'schema':'nursind.structural.ocr.summary.v1','report_identity':report['identity'],'methods':summarize(report)});print(json.dumps(summary,ensure_ascii=False) if a.json else f"B3 summary | methods={len(summary['methods'])} | {a.output/'summary.json'}");return 0
 if a.saved_pipeline:
  from core.tools.structural_ocr_saved import compare
  result=compare(a.dataset,a.output,gold_only=not a.all);print(json.dumps(result,ensure_ascii=False) if a.json else f"Saved pipeline | cases={len(result['rows'])} | {a.output/'saved-pipeline-report.json'}");return 0
 result=run(a.dataset,a.b2,a.output,methods=a.strategy or STRATEGIES,segmentation=a.segmentation,gold_only=not a.all,max_calls=a.max_calls,budget_seconds=a.budget_seconds,resume=a.resume)
 print(json.dumps(result,ensure_ascii=False) if a.json else f"B3 | {result['counts']} | {a.output/'report.json'}")
 return 0
if __name__=='__main__':raise SystemExit(main())
