from _bootstrap import bootstrap
bootstrap()

from pathlib import Path
import argparse
import json
import logging
from core.drive.logging_utils import setup_logging
from core.workspace.coverage_obligations import BLOCKS, run, run_batch


logger = logging.getLogger(__name__)


def main(argv=None):
    p=argparse.ArgumentParser(description='Read-only coverage obligations and bounded regional recovery proposals')
    p.add_argument('--runs',type=Path,default=Path('runs'))
    p.add_argument('--out',type=Path)
    p.add_argument('--revision',type=int)
    p.add_argument('--block',choices=BLOCKS)
    p.add_argument('--limit',type=int)
    p.add_argument('--visual',type=Path,action='append',default=[])
    p.add_argument('--replay',type=Path,action='append',default=[])
    p.add_argument('--batch-journal',type=Path)
    p.add_argument('--execute-selected-local',action='store_true')
    p.add_argument('--max-seconds',type=float,default=900)
    p.add_argument('--batch-offset',type=int,default=0)
    p.add_argument("--json",action="store_true",help="Print the full machine-readable summary")
    p.add_argument("--verbose",action="store_true",help="Enable debug logs on stderr")
    a=p.parse_args(argv)
    setup_logging(a.verbose)
    if a.batch_journal:
        if a.out or a.revision or a.block or a.limit or a.visual or a.replay:p.error('batch uses only --runs, --batch-journal, --max-seconds and optional --execute-selected-local')
        result=run_batch(a.runs,a.batch_journal,execute=a.execute_selected_local,max_seconds=a.max_seconds,offset=a.batch_offset)
    else:
        if a.execute_selected_local or a.revision is None or a.out is None:p.error('census requires --out and --revision; it cannot execute OCR')
        if a.limit is not None and a.limit<=0:p.error('limit must be positive')
        result=run(a.runs,a.out,a.revision,a.block,a.limit,a.visual,a.replay)
    if a.json:
        print(json.dumps(result,indent=2))
    elif a.batch_journal:
        print(f"Coverage batch: {result['status']}, selected={result['selected']}, new OCR regions={result['new_ocr_regions']}, deferred={result['budget_deferred']}, publication=none. Report: {result['report_path']}")
    else:
        print(f"Coverage census: {result['processed']}/{result['expected_pages']} pages, queued={result['queued']}, no OCR or canonical changes. Report: {a.out}")
    return 2 if a.batch_journal and result['status']=='PARTIAL' else 0


if __name__=='__main__':raise SystemExit(main())
