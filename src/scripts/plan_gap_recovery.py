"""Read-only plan for hierarchical gap recovery; optional bounded local OCR evidence."""
import argparse
import json
from pathlib import Path
import sqlite3
import zlib
from contextlib import closing
from _bootstrap import bootstrap
bootstrap()
from core.drive.fs_utils import atomic_output
from core.drive.logging_utils import setup_logging
from core.integration.workspace_review import registered_workspace
from core.pipeline.progress import progress_operation
from core.run_manifest import select_lots
from core.workspace.recovery_plan import plan_page
from core.workspace.expected_punch_gaps import attach, page_gaps
from core.workspace.recovery_probe import probe_task
from core.documents.pdf_sources import PDFSources
from core.documents.ocr_recovery_reader import CellReader
from collections import Counter


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run',required=True,type=Path);p.add_argument('--lot',action='append');p.add_argument('--ref',action='append');p.add_argument('--out',required=True,type=Path)
    p.add_argument('--geometry',action='store_true',help='Include exact operational geometry diagnostic snapshot')
    p.add_argument('--all-low-tokens',action='store_true',help='Include all frozen low-confidence/malformed tokens, even READY pages')
    p.add_argument('--probe',action='store_true',help='Opt-in bounded local OCR proposals, no publication');p.add_argument('--max-attempts',type=int,default=5)
    args=p.parse_args(argv);setup_logging(False)
    if args.probe and (not args.ref or len(args.ref)>20 or not 1<=args.max_attempts<=20):p.error('Probe needs up to 20 exact refs and 1-20 attempts')
    roots=select_lots(args.run,args.lot);registered=registered_workspace(roots)
    if not registered:raise ValueError('No Workspace registered')
    ws,lots=registered;out=args.out.resolve()
    if out.exists() or out==ws.path or any(out.is_relative_to(Path(r).resolve()) for r in roots.values()):raise ValueError('Choose a new report outside operational artifacts')
    report={'schema':'nursind.gap_recovery_plan.run.v1','scope':dict(block=args.run.name,lots=sorted(lots.values())), 'plans':[],'counts':{},'probes':[],'probe_attempts':0}
    with closing(sqlite3.connect(ws.path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory=sqlite3.Row;db.execute('pragma query_only=ON');db.execute('BEGIN');report['workspace_revision']=ws._revision(db)
        if args.geometry and attach(db,report['workspace_revision'])!='current':raise ValueError('Geometry snapshot stale or missing')
        scope=[]
        for lot in sorted(set(lots.values())):
            if args.ref:
                scope.extend((lot,ref) for ref in dict.fromkeys(args.ref) if db.execute('select 1 from pages where lot=? and ref=?',(lot,ref)).fetchone())
            else:
                sql="select ref from explorer_projection where lot=? and stage='effective' and open_gaps>0"
                if args.all_low_tokens:sql="select ref from explorer_projection where lot=? and stage='effective'"
                if args.geometry:sql+=" UNION SELECT ref FROM geometry_gaps.candidate_pages WHERE lot=?"
                scope.extend((lot,r[0]) for r in db.execute(sql+" ORDER BY ref",(lot,lot) if args.geometry else (lot,)))
        if args.ref and set(args.ref)!={ref for _,ref in scope}:raise ValueError('Unknown page outside selected scope')
        counts=Counter()
        reader=CellReader() if args.probe else None
        with progress_operation('Recovery hierarchy | '+args.run.name,total=len(scope)) as progress:
            for lot,ref in scope:
                row=db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()
                if not row:raise ValueError('Missing detail projection')
                page=json.loads(zlib.decompress(row[0]))['page']
                geometry=[]
                if args.geometry:
                    state,geometry=page_gaps(db,lot,page,report['workspace_revision'])
                    if state!='current':raise ValueError('Geometry page changed')
                plan=plan_page(page,geometry_gaps=geometry,all_low_tokens=args.all_low_tokens);plan['lot']=lot
                if plan['tasks']:report['plans'].append(plan);counts.update(plan['counts'])
                if args.probe and report['probe_attempts']<args.max_attempts:
                    original=ws._parsed_page(db,lot,ref)
                    for task in plan['tasks']:
                        if task['status']!='queued' or task['action'] not in ('reread_token','reread_region','reread_row'):continue
                        if report['probe_attempts']>=args.max_attempts:break
                        report['probe_attempts']+=1;progress.set_activity('OCR evidence probe')
                        try:entry=probe_task(original,page,task,PDFSources(ws.path.parent/'sources'),reader=reader)
                        except (ValueError,OSError,RuntimeError,ImportError) as exc:entry={'task_id':task['task_id'],'status':'failed','error':type(exc).__name__}
                        report['probes'].append(dict(lot=lot,ref=ref,**entry))
                progress.advance()
            report.update(counts=dict(counts),pages=len(scope));progress.finish(details=f'tasks={sum(counts.values())}')
        db.rollback()
    with atomic_output(out,encoding='utf-8') as stream:json.dump(report,stream,ensure_ascii=False,indent=2,allow_nan=False)
    print(f"Recovery plan | pages={report['pages']} | queued={counts['queued']} | deferred={counts['deferred']} | manual={counts['manual']} | blocked={counts['blocked']} | probes={report['probe_attempts']} | {out}")
    return 0

if __name__=='__main__':raise SystemExit(main())
