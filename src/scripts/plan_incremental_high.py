"""Read-only high-value census of new B1 traces; no OCR execution option."""
import argparse
import json
from pathlib import Path
import sqlite3
from _bootstrap import bootstrap
bootstrap()
from core.workspace import analysis_incremental_high as high
from core.workspace import analysis_recovery_queue as q
from core.workspace.geometry_recovery import write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs-root',required=True,type=Path)
    p.add_argument('--receipt-index',required=True,type=Path)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--old-report',required=True,type=Path)
    p.add_argument('--job-id',required=True)
    p.add_argument('--max-pages',type=int)
    p.add_argument('--refresh-receipts',action='store_true')
    a=p.parse_args(argv)
    if 'diagnostics' not in a.out.resolve().parts:raise ValueError('diagnostics_output_required')
    if a.refresh_receipts:
        index=q.initialize(a.receipt_index);index.row_factory=sqlite3.Row
        refresh=q.refresh_receipts(index,a.runs_root)
    else:
        index=sqlite3.connect(a.receipt_index.resolve().as_uri()+'?mode=ro',uri=True);index.row_factory=sqlite3.Row
        refresh={'read_only_receipt_index':True}
    db=high.initialize(a.out/'incremental-high.sqlite')
    report=high.census(index,db,a.runs_root/'diagnostics/analyze-documents/blocco-1/analysis.sqlite',
                       a.runs_root/'.workspace.sqlite',a.job_id,a.old_report,max_pages=a.max_pages)
    db.close();index.close();write(a.out/'report.json',report)
    print(json.dumps(dict(receipts=refresh,report=report),ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
