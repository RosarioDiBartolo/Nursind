"""Diagnose full-month row holes; dry-run unless --apply is explicit.

Automatic publication uses only independently matched frozen OCR tokens. Regional OCR is opt-in evidence-only; no AI calls.
"""
import argparse
import json
import logging
from pathlib import Path
import sqlite3

from _bootstrap import bootstrap
bootstrap()

from core.drive.fs_utils import atomic_output
from core.drive.logging_utils import setup_logging
from core.integration.workspace_review import registered_workspace
from core.pipeline.progress import compact_progress, progress_operation
from core.pipeline.fingerprints import fingerprint
from core.run_manifest import select_lots


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run',required=True,type=Path)
    p.add_argument('--lot',action='append')
    p.add_argument('--ref',action='append',help='Exact page identity; repeat for multiple pages')
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--apply',action='store_true')
    p.add_argument('--resume',action='store_true',help='Resume the exact interrupted report at its last Workspace revision')
    p.add_argument('--recover',action='store_true')
    p.add_argument('--regional-ocr',action='store_true',help='Opt-in local OCR shadow report; no publication, exact --ref required')
    p.add_argument('--regional-limit',type=int,default=5,help='Maximum OCR attempts (1-20)')
    p.add_argument('--regional-timeout',type=int,default=30,help='Per-attempt inference timeout (1-60 seconds)')
    p.add_argument('--json',action='store_true')
    p.add_argument('--verbose',action='store_true')
    args=p.parse_args(argv); setup_logging(args.verbose); log=logging.getLogger(__name__)
    try:
        if args.regional_ocr and (args.resume or args.apply or not args.ref or len(args.ref)>20 or not 1<=args.regional_limit<=20 or not 1<=args.regional_timeout<=60):
            raise ValueError('Regional OCR requires up to 20 explicit refs, bounded attempts, and no --apply')
        roots=select_lots(args.run,args.lot); registered=registered_workspace(roots)
        if not registered:raise ValueError('No Workspace registered')
        ws,lots=registered; output=args.out.resolve()
        if output==ws.path or output.name.startswith(ws.path.name+'-') or any(output.is_relative_to(Path(r).resolve()) for r in roots.values()):raise ValueError('Report must be outside artifacts and DB')
        if output.exists() and not args.resume:raise ValueError('Choose a new report path; existing reports are retained')
        if args.resume and not output.exists():raise ValueError('Resume requires an existing checkpoint report')
        with ws.transaction() as db:
            revision=ws._revision(db); scope=[]
            for lot in sorted(set(lots.values())):
                if args.ref:
                    scope.extend((lot,ref) for ref in dict.fromkeys(args.ref) if db.execute('SELECT 1 FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone())
                else:
                    scope.extend((lot,row[0]) for row in db.execute('SELECT ref FROM pages WHERE lot=? ORDER BY ref',(lot,)))
            if args.ref and set(args.ref)!={ref for _,ref in scope}:raise ValueError('Unrecognized ref outside selected lots')
        report={'schema':'nursind.missing_rows.scan.v1','scope':dict(block=args.run.name,lots=sorted(lots.values())), 'initial_revision':revision,'revision':revision,'dry_run':not args.apply,'recover':args.recover,'status':'running','total':len(scope),'processed':0,'counts':{k:0 for k in ('detected','added','recovered','unresolved','skipped')},'pages':[],'regional_ocr':args.regional_ocr,'regional_attempts':0,'regional_proposals':0,'regional_deferred':0}
        scope_identity=fingerprint([scope,not args.apply,args.recover,args.regional_ocr])
        report['scope_identity']=scope_identity
        if args.resume:
            prior=json.loads(output.read_text(encoding='utf-8-sig'))
            if (prior.get('schema')!=report['schema'] or prior.get('scope_identity')!=scope_identity or prior.get('revision')!=revision or
                    prior.get('status') not in ('running','partial','failed') or type(prior.get('processed')) is not int or not 0<=prior['processed']<=len(scope)):
                raise ValueError('Resume checkpoint no longer matches current scope/revision; restart with a new report')
            report=prior;report['status']='running'
        def save():
            with atomic_output(output,encoding='utf-8') as stream:json.dump(report,stream,ensure_ascii=False,indent=2,allow_nan=False)
        save()
        with progress_operation('Missing daily rows | '+args.run.name,total=len(scope)-report['processed']) as progress:
            try:
                for lot,ref in scope[report['processed']:]:
                    progress.set_activity('verifica pagina nella revisione corrente')
                    with compact_progress():result=ws.scan_missing_rows(lot,ref,expected=revision,recover=args.recover,dry_run=not args.apply)
                    revision=result['revision'];report['revision']=revision
                    if args.regional_ocr and result.get('gaps') and result.get('skipped',0)<len(result['gaps']):
                        from core.documents.missing_row_regional import regional_proposal
                        from core.documents.pdf_sources import PDFSources
                        from core.documents.ocr import OcrError
                        detail=ws.page(lot,ref)
                        if detail['revision']!=revision:raise ValueError('Workspace changed during regional OCR planning')
                        states={g['gap_id']:g['status'] for g in detail['page']['gaps']}
                        regional=[]
                        for gap in result['gaps']:
                            if states.get(gap['gap_id']) not in (None,'OPEN'):continue
                            if report['regional_attempts']>=args.regional_limit:
                                report['regional_deferred']+=1;regional.append(dict(gap_id=gap['gap_id'],status='deferred_budget'));continue
                            report['regional_attempts']+=1
                            progress.set_activity('OCR regionale locale | tentativi='+str(report['regional_attempts']))
                            try:
                                entry=regional_proposal(detail['parsed'],gap,PDFSources(ws.path.parent/'sources'),timeout=args.regional_timeout)
                                report['regional_proposals']+=bool(entry.get('proposal'))
                            except (OcrError,ValueError,OSError,RuntimeError) as exc:
                                entry=dict(gap_id=gap['gap_id'],status='failed',error=type(exc).__name__)
                                log.warning('OCR regionale non riuscito: %s',type(exc).__name__)
                            regional.append(entry)
                        result['regional']=regional
                        with ws.transaction() as db:ws._check(db,revision)
                    for key in report['counts']:report['counts'][key]+=result.get(key,0)
                    if result.get('detected') or result.get('added') or result.get('recovered'):
                        report['pages'].append({'lot':lot,'page_ref':ref,**result})
                    report['processed']+=1;progress.advance()
                    if args.apply or args.regional_ocr or report['processed']%100==0:save()
                report['status']='partial' if any(r.get('status') in ('failed','source_missing_or_invalid','deferred_budget') for p in report['pages'] for r in p.get('regional',[])) else 'success';save();progress.finish(status=report['status'],details=f'candidati={report["counts"]["detected"]} | output={output}')
            except BaseException:
                report['status']='partial' if report['processed'] else 'failed';save();progress.finish(status=report['status'],details=f'output={output}');raise
        print(json.dumps(report,ensure_ascii=False,allow_nan=False) if args.json else f'Righe mancanti | pagine={report["processed"]}/{report["total"]} | candidati={report["counts"]["detected"]} | aggiunti={report["counts"]["added"]} | recuperati={report["counts"]["recovered"]} | dry_run={report["dry_run"]} | regional={report["regional_proposals"]}/{report["regional_attempts"]} | differiti={report["regional_deferred"]} | output={output}')
        return 2 if report['status']=='partial' else 0
    except (ValueError,OSError,sqlite3.Error,KeyError) as exc:
        log.error('Scansione interrotta: %s',type(exc).__name__);return 2


if __name__=='__main__':raise SystemExit(main())
