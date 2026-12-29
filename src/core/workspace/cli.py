"""Unified Workspace CLI. Logs go to stderr, structured results to stdout."""
import argparse
import json
import logging
import os
from datetime import datetime
from pathlib import Path

from core.workspace.store import Workspace
from core.workspace.composition import Profile
from core.workspace.review_scope_import import integrate_review
from core.drive.logging_utils import setup_logging

LABELS={'imported':'IMPORT','refreshed':'REFRESH','synced':'SYNC','already_current':'INVARIATO',
        'missing_parsed':'PARSED MANCANTE','not_imported':'NON IMPORTATO','blocked':'BLOCCATO','failed':'ERRORE'}
BULK=('status','update','import','refresh','sync','inspect','import-block')


def _options(parser,*,root=False):
    default=None if root else argparse.SUPPRESS
    parser.add_argument('--db',type=Path,default=default,help='Percorso SQLite (default: runs/.workspace.sqlite)')
    parser.add_argument('--runs',type=Path,default=Path(os.getenv('NURSIND_RUNS','runs')) if root else argparse.SUPPRESS)
    for name in ('json','verbose','debug','quiet'):
        parser.add_argument('--'+name,action='store_true',default=False if root else argparse.SUPPRESS)


def configure(parser):
    _options(parser,root=True)
    sub=parser.add_subparsers(dest='workspace_command',required=True)
    sub.add_parser('init',help='Inizializza il database')
    checkpoints=sub.add_parser('checkpoint-status',help='Stato checkpoint del lotto, senza leggere gli output')
    _options(checkpoints)
    checkpoints.add_argument('lot',help='Identità lotto relativa alla radice del Workspace')
    imp=sub.add_parser('import-lot',help='Importa un lotto da un percorso esplicito')
    imp.add_argument('lot')
    imp.add_argument('artifacts',type=Path)
    for name in BULK:
        cmd=sub.add_parser(name,help={
            'status':'Mostra cosa necessita aggiornamento',
            'update':'Importa, sincronizza e aggiorna automaticamente',
            'import':'Importa soltanto lotti non registrati',
            'refresh':'Rigenera proiezioni dai dati nel database',
            'sync':'Acquisisce nuove generazioni Parsed',
            'inspect':'Diagnostica delle proiezioni e delle fonti',
            'import-block':'Alias storico di update'}[name])
        _options(cmd)
        cmd.add_argument('scope',nargs='?',help='Percorso lotto (refresh/sync) o blocco (import-block)')
        cmd.add_argument('--block',help='Nome del blocco')
        cmd.add_argument('--lot',help='Nome o percorso completo del lotto')
        if name not in ('status','inspect'):
            cmd.add_argument('--workers',type=int,default=min(4,os.cpu_count() or 1))
            cmd.add_argument('--force',action='store_true',help='Ricomponi anche documenti invariati')
            cmd.add_argument('--dry-run',action='store_true',help='Mostra il piano senza scrivere')
            cmd.add_argument('--report',type=Path,help='Percorso report JSON dettagliato')
    for name in ('sources','pages','compose','compare','period','revoke','activate','delete-manual','reset-manual','edit-manual','integrate','delivery','counts','detached'):
        cmd=sub.add_parser(name)
        _options(cmd)
        cmd.add_argument('lot')
        if name=='compose':
            for switch in ('ai','manual','adjacent','period-recovery'):
                cmd.add_argument('--no-'+switch,action='store_true')
            cmd.add_argument('--disable-source',action='append',default=[])
        if name=='period':
            cmd.add_argument('page_ref')
            cmd.add_argument('period')
        if name in ('delete-manual','reset-manual','edit-manual'):
            cmd.add_argument('page_ref')
            if name!='reset-manual':
                cmd.add_argument('source_id')
            if name=='edit-manual':
                cmd.add_argument('changes',type=json.loads)
        if name in ('revoke','activate'):
            cmd.add_argument('source_id')
            if name=='activate':
                cmd.add_argument('--replace',action='store_true')
        if name=='pages':
            cmd.add_argument('--missing-period',action='store_true')
            cmd.add_argument('--employee',default='')
            cmd.add_argument('--name',default='')
            cmd.add_argument('--open-only',action='store_true')
            cmd.add_argument('--offset',type=int,default=0)
        if name=='integrate':
            cmd.add_argument('response',type=Path)
            cmd.add_argument('--package',type=Path,required=True)
            cmd.add_argument('--run',type=Path,required=True)
            cmd.add_argument('--assignment',required=True)
            cmd.add_argument('--approved-review-scope', nargs=2, action='append', default=[],
                             metavar=('RECEIPT', 'SHA256'),
                             help='Attestazione pagina e impronta JSON approvata indipendentemente, ripetibile')
    return parser


def _table(headers,rows):
    rows=[[str(x) for x in row] for row in rows]
    widths=[max([len(h),*(len(row[i]) for row in rows)]) for i,h in enumerate(headers)]
    def line(row):
        return '  '.join(value.ljust(widths[i]) for i,value in enumerate(row)).rstrip()
    print(line(headers))
    print(line(['-'*n for n in widths]))
    for row in rows:
        print(line(row))


def _plan_output(plan):
    _table(['Lotto','Parsed','Proiezioni','Operazione','Documenti','Da comporre','Da proiettare','Riusabili'],
           [[r['lot'],r['parsed'],r['projection'],r['operation'].upper(),r['documents'],
             r['composition_pending'],r['projection_pending'],r['reusable_documents']] for r in plan])


def _result_output(result):
    _table(['Lotto','Esito','Secondi','Ricomposti','Riproiettati','Riusati','Timbrature','Da revisionare'],
           [[r['lot'],LABELS.get(r['status'],r['status']),r['seconds'],r.get('recomposed','-'),
             r.get('reprojected','-'),r.get('reused','-'),r.get('ready_events','-'),r.get('recovery_pages','-')] for r in result['lots']])
    print(f"\nEsito: {result['status'].upper()} | durata {result['seconds']:.1f}s")
    print(' | '.join(f'{LABELS.get(k,k)}: {v}' for k,v in result['counts'].items() if v))
    print('Report: '+result['report'])


def run(args):
    args.command=args.workspace_command
    setup_logging(args.verbose or args.debug,force=True)
    if args.quiet:
        logging.getLogger().setLevel(logging.WARNING)
    ws=Workspace(args.db or args.runs/'.workspace.sqlite')
    if args.command=='checkpoint-status':
        from core.pipeline.progress import progress_operation
        with progress_operation(f'Checkpoint status | {args.lot} | {ws.path}') as progress:
            result=ws.checkpoint_status(args.lot)
            progress.finish(details=f"revision={result['revision']} | steps={len(result['steps'])}")
        if args.json:
            print(json.dumps(result,ensure_ascii=False))
        else:
            print(f"Lotto={args.lot} | revisione={result['revision']} | completo={result['complete']} | "
                  f"DB={ws.path}")
            for step,counts in result['steps'].items():
                print(step + ': ' + ' '.join(f'{key}={value}' for key,value in sorted(counts.items())))
        return 0
    if args.command in BULK:
        from core.workspace.migrate import plan_lots,update_scope
        from core.pipeline.progress import compact_progress
        block,lot=args.block,args.lot
        if args.scope:
            if block or lot:
                raise ValueError('Usa un percorso posizionale oppure --block/--lot')
            if args.command in ('refresh','sync','inspect'):
                lot=args.scope
            else:
                block=args.scope
        action='update' if args.command in ('status','inspect','import-block') else args.command
        if args.command in ('status','inspect'):
            plan=plan_lots(ws,args.runs,block,lot,action=action)
            if args.command=='inspect' and ws.path.is_file():
                with ws.transaction() as db:
                    has_checkpoint=db.execute("SELECT 1 FROM sqlite_master WHERE name='document_projection'").fetchone()
                    for row in plan:
                        if not row['managed']:
                            continue
                        key=row['lot']
                        row['sources']=dict(db.execute('SELECT kind,count(*) FROM sources WHERE lot=? AND active=1 GROUP BY kind',(key,)))
                        row['checkpoint_documents']=db.execute('SELECT count(*) FROM document_projection WHERE lot=?',(key,)).fetchone()[0] if has_checkpoint else 0
            if args.json:
                print(json.dumps(dict(plan=plan),ensure_ascii=False,indent=2))
            else:
                _plan_output(plan)
                if args.command=='inspect':
                    print('\nFonti attive e checkpoint:')
                    _table(['Lotto','AI','Storico','Decisioni manuali','Documenti con checkpoint'],
                           [[r['lot'],r.get('sources',{}).get('ai',0),r.get('sources',{}).get('history',0),
                             r.get('sources',{}).get('review',0),r.get('checkpoint_documents',0)] for r in plan if r['managed']])
            return 0
        if args.verbose or args.debug:
            result=update_scope(ws,args.runs,block,lot,action=action,workers=args.workers,force=args.force,dry_run=args.dry_run)
        else:
            with compact_progress():
                result=update_scope(ws,args.runs,block,lot,action=action,workers=args.workers,force=args.force,dry_run=args.dry_run)
        if args.dry_run:
            if args.json:
                print(json.dumps(result,ensure_ascii=False))
            else:
                _plan_output(result['plan'])
            return 0
        from core.drive.io_json import write_json
        report=args.report or args.runs/'.workspace-reports'/(datetime.now().strftime('%Y%m%d_%H%M%S_%f')+'_'+action+'.json')
        report.parent.mkdir(parents=True,exist_ok=True)
        result['report']=str(report)
        write_json(str(report),result)
        if args.json:
            print(json.dumps(result,ensure_ascii=False))
        else:
            _result_output(result)
        return 0 if result['status']=='success' else 1
    if args.command=='init':
        ws.initialize()
        result={'initialized':True}
    else:
        result=run_legacy(args,ws)
    if args.command == 'integrate' and not args.json:
        print(f"Revisione {result['revision']} | fonti associate {len(result['sources'])} | DB {ws.path}")
    else:
        print(json.dumps(result,ensure_ascii=False))
    return 0


def run_legacy(args,ws):
    if args.command=='import-lot':
        result = ws.import_lot(args.lot,args.artifacts)
    elif args.command in ('delivery','counts'):
        from core.workspace.delivery import build_lot
        result=build_lot(ws,args.lot,args.runs,publish=args.command=='delivery')
    elif args.command=='detached':
        result=[{k:v for k,v in item.items() if k!='payload'} for item in ws.detached(args.lot)]
    elif args.command=='sources':
        result = [{k:v for k,v in s.items() if k!='payload'} for s in ws.sources(args.lot)]
    elif args.command=='pages':
        result = ws.pages(args.lot,employee=args.employee,name=args.name,missing_period=args.missing_period,
                          open_only=args.open_only,offset=args.offset)
    elif args.command=='compose':
        p = Profile(ai=not args.no_ai,manual=not args.no_manual,historical_ai=not args.no_ai,
                    adjacent_recovery=not args.no_adjacent,period_recovery=not args.no_period_recovery,
                    disabled_sources=tuple(args.disable_source))
        result = summary(ws.compose(args.lot,p))
    elif args.command=='compare':
        # One read transaction pins both sides to exactly the same sources.
        with ws.transaction() as db:
            result = {'baseline':summary(ws._compose(db,args.lot,Profile(adjacent_recovery=False))),
                      'candidate':summary(ws._compose(db,args.lot))}
    elif args.command=='period':
        page = ws.set_period(args.lot,args.page_ref,args.period)
        result = {k:page[k] for k in ('revision','source_id','ready_delta','coverage')}
    elif args.command in ('delete-manual','reset-manual','edit-manual'):
        if args.command=='edit-manual':
            page=ws.edit_manual_source(args.lot,args.page_ref,args.source_id,args.changes)
        else:
            page=ws.delete_manual_sources(args.lot,args.page_ref,getattr(args,'source_id',None))
        result={k:page[k] for k in ('revision','ready','coverage')}
    elif args.command in ('revoke','activate'):
        page = ws.set_active(args.lot,args.source_id,args.command=='activate',replace=getattr(args,'replace',False))
        result = {k:page[k] for k in ('revision','ready','coverage')}
    else:
        result = integrate_review(ws, args)
    return result


def summary(result):
    report=result['report']
    return dict(revision=result['revision'],profile=result['profile'],ready_events=report['ready_events'],
                gap_states=report['gap_states'],coverage=report['event_coverage']['summary'])


def main(argv=None):
    from dotenv import load_dotenv
    load_dotenv(Path.cwd()/'.env',override=False)
    parser=configure(argparse.ArgumentParser(prog='nursind workspace',description=__doc__))
    try:
        return run(parser.parse_args(argv))
    except (ValueError,OSError,KeyError) as exc:
        parser.exit(1,f'Workspace: {exc}\n')
