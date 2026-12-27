"""Build/persist exact receipt index and census of completed Analyze Documents traces."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.analysis_recovery_queue import initialize,refresh_receipts,census
from core.workspace.geometry_recovery import write


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs-root',required=True,type=Path)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--block',choices=('Blocco 1','Blocco 2-input','both'),default='both')
    p.add_argument('--max-pages',type=int)
    a=p.parse_args(argv)
    if 'diagnostics' not in a.out.resolve().parts:raise ValueError('diagnostics_output_required')
    db=initialize(a.out/'queue.sqlite')
    db.row_factory=__import__('sqlite3').Row
    refreshed=refresh_receipts(db,a.runs_root)
    results=[]
    for block,folder in (('Blocco 1','blocco-1'),('Blocco 2-input','blocco-2-input')):
        if a.block not in (block,'both'):continue
        report=census(db,a.runs_root/'diagnostics/analyze-documents'/folder/'analysis.sqlite',a.runs_root/'.workspace.sqlite',block,max_pages=a.max_pages)
        write(a.out/f'{folder}-report.json',report);results.append(report)
    db.close()
    print(json.dumps(dict(receipts=refreshed,reports=results),ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
