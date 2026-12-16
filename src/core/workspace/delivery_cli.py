"""Manage stable local delivery groups and explicitly publish them to Drive."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json
import logging
import os
from time import perf_counter

from core.workspace.store import Workspace
from core.workspace.delivery import (build_group, group_identity, read_receipt,
                                     receipt_current, MANIFEST)
from core.workspace.delivery_drive import config, bind, folder_url, read_state
from core.tools.consegna.plan import discover
from core.pipeline.task_store import run_lease
from core.pipeline.progress import progress_operation
from core.pipeline.fingerprints import file_digest
from core.drive.io_json import write_json
from core.drive.logging_utils import setup_logging

logger=logging.getLogger(__name__)


def configure(parser):
    commands=parser.add_subparsers(dest='delivery_command',required=True)
    for name,help_text in (
        ('status','Stato locale e ultima pubblicazione registrata'),
        ('generate','Genera solo gruppi mancanti o obsoleti dal Workspace'),
        ('publish','Pubblica consegne locali aggiornate su Drive'),
        ('update','Genera e pubblica su Drive'),
        ('bind','Configura la cartella Drive del blocco')):
        cmd=commands.add_parser(name,help=help_text)
        cmd.add_argument('--runs',type=Path,default=Path(os.getenv('NURSIND_RUNS','runs')))
        cmd.add_argument('--db',type=Path)
        cmd.add_argument('--block',required=True)
        cmd.add_argument('--json',action='store_true')
        cmd.add_argument('--verbose',action='store_true')
        cmd.add_argument('--quiet',action='store_true')
        if name=='bind':
            cmd.add_argument('--drive-folder',required=True)
            cmd.add_argument('--no-discover',action='store_true',help='Salva soltanto ID blocco, senza leggere Drive')
            continue
        cmd.add_argument('--lot',help='Nome gruppo o percorso di un lotto membro (seleziona l’intero gruppo)')
        if name in ('generate','update'):
            cmd.add_argument('--workers',type=int,default=min(4,os.cpu_count() or 1))
            cmd.add_argument('--force',action='store_true')
        if name in ('publish','update'):
            cmd.add_argument('--adopt-existing',action='store_true',
                             help='Autorizza il primo aggiornamento dei file Drive già presenti')
        cmd.add_argument('--dry-run',action='store_true')
    return parser


def select_groups(runs,block,lot=None):
    groups=discover(block)
    if lot is not None:
        groups=[g for g in groups if g.name==lot or any(
            root.relative_to(runs).as_posix()==lot or root.relative_to(block).as_posix()==lot
            for root in g.roots)]
        if len(groups)!=1:
            raise ValueError('Gruppo non trovato o ambiguo')
    return groups


def status_group(workspace,runs,block,group):
    folder=block/'Consegna-v2'/group.name
    receipt=read_receipt(folder)
    state=read_state(block/'.delivery-state'/group.name/'drive.json')
    binding=config(block)
    if state.get('root_id')!=binding.get('drive_folder_id'):
        state={}
    row=dict(group=group.name,lots=len(group.roots),rule=group.rule,
             local='missing' if not folder.exists() else 'unverified',drive='unconfigured',
             output=str(folder.relative_to(runs)),drive_url=folder_url(state.get('folder_id') or binding.get('groups',{}).get(group.name)),
             block_drive_url=folder_url(binding.get('drive_folder_id')))
    if binding.get('drive_folder_id'):
        row['drive']='not_published'
    try:
        with workspace.transaction() as db:
            current=group_identity(workspace,db,runs,group)
        row['fingerprint']=current['fingerprint']
        if receipt:
            row.update(local='current' if receipt_current(folder,receipt,current) else 'outdated',
                       generated_at=receipt.get('generated_at'),ready_events=receipt.get('ready_events'),
                       total_shifts=receipt.get('total_shifts'),recovery_pages=receipt.get('recovery_pages'))
    except (ValueError,OSError,KeyError,RuntimeError) as exc:
        row.update(local='blocked',detail=str(exc))
    if state.get('status')=='publishing':
        row['drive']='partial'
    elif state.get('status')=='published':
        row['drive']=('published_recorded' if row['local']=='current' and
            state.get('fingerprint')==row.get('fingerprint') and
            (folder/MANIFEST).is_file() and state.get('manifest_sha256')==file_digest(folder/MANIFEST)
            else 'outdated')
    return row


def execute(workspace,runs,block,groups,action,*,workers=1,force=False,adopt=False,dry_run=False):
    rows=[]
    drive=None
    with progress_operation('Consegne | gruppi',total=len(groups)) as progress:
        for i,group in enumerate(groups,1):
            t=perf_counter()
            progress.set_activity(group.name)
            logger.info('[%d/%d] %s | %d lotti | %s',i,len(groups),group.name,len(group.roots),action.upper())
            row=dict(group=group.name)
            try:
                row=status_group(workspace,runs,block,group)
                if action=='status' or dry_run:
                    row['status']='blocked' if row['local']=='blocked' else 'planned'
                else:
                    if row['local']=='blocked':
                        raise ValueError(row['detail'])
                    folder=block/'Consegna-v2'/group.name
                    with run_lease(block/'.delivery-state'/group.name/'.delivery.lock'):
                        if action in ('generate','update'):
                            generated=build_group(workspace,runs,block,group,workers=workers,target=folder,force=force)
                            row.update(status=generated['status'],ready_events=generated['ready_events'],
                                       total_shifts=generated['total_shifts'],recovery_pages=generated['recovery_pages'],
                                       employees_recomputed=generated['employees_recomputed'])
                        if action in ('publish','update'):
                            # Reject obsolete snapshots, including edits made
                            # while the local reports were being generated.
                            with workspace.transaction() as db:
                                current=group_identity(workspace,db,runs,group)
                            receipt=read_receipt(folder)
                            if not receipt_current(folder,receipt,current):
                                raise ValueError('Consegna locale non aggiornata; eseguire generate')
                            if not config(block).get('drive_folder_id'):
                                raise ValueError('Cartella Drive non configurata; eseguire delivery bind')
                            from core.workspace.delivery_drive import drive_client,publish_group
                            if drive is None:
                                drive=drive_client()
                            row.update(publish_group(drive,block,group.name,folder,receipt,adopt=adopt))
                        current_status=status_group(workspace,runs,block,group)
                        row.update({k:v for k,v in current_status.items() if k!='status'})
            except Exception as exc:
                logger.warning('%s | %s',group.name,str(exc))
                logger.debug('Dettaglio generazione/pubblicazione',exc_info=True)
                row.update(status='failed',detail=str(exc))
            row['seconds']=round(perf_counter()-t,3)
            rows.append(row)
            logger.info('%s | %s | %.1fs | timbrature=%s | turni=%s | pagine=%s',
                        group.name,row['status'],row['seconds'],row.get('ready_events','-'),
                        row.get('total_shifts','-'),row.get('recovery_pages','-'))
            progress.advance()
        counts=dict(Counter(r['status'] for r in rows))
        bad=counts.get('failed',0)+counts.get('blocked',0)
        status='failed' if bad==len(rows) else 'partial' if bad else 'success'
        progress.finish(status=status,details=str(counts))
    return dict(status=status,counts=counts,groups=rows)


def run(args):
    from core.workspace.cli import _table
    setup_logging(args.verbose,force=True)
    if args.quiet:
        logging.getLogger().setLevel(logging.WARNING)
    runs=args.runs.resolve(strict=True)
    block=(runs/args.block).resolve(strict=True)
    if block.parent!=runs or not block.is_dir():
        raise ValueError('Blocco non valido')
    if args.delivery_command=='bind':
        from core.workspace.delivery_drive import drive_client
        result=bind(block,args.drive_folder,drive=None if args.no_discover else drive_client(write=False))
        print(json.dumps(result,ensure_ascii=False) if args.json else result['drive_url'])
        return 0
    groups=select_groups(runs,block,args.lot)
    workspace=Workspace(args.db or runs/'.workspace.sqlite')
    result=execute(workspace,runs,block,groups,args.delivery_command,
                   workers=getattr(args,'workers',1),force=getattr(args,'force',False),
                   adopt=getattr(args,'adopt_existing',False),dry_run=args.dry_run)
    if args.delivery_command!='status' and not args.dry_run:
        path=block/'.delivery-state'/'reports'/(datetime.now().strftime('%Y%m%d_%H%M%S_%f')+'.json')
        result['report']=str(path)
        write_json(str(path),result)
    if args.json:
        print(json.dumps(result,ensure_ascii=False))
    else:
        _table(['Gruppo','Lotti','Locale','Drive','Esito','Turni','Secondi'],[
            [r['group'],r.get('lots','-'),r.get('local','-'),r.get('drive','-'),r['status'],
             r.get('total_shifts','-'),r['seconds']] for r in result['groups']])
        for r in result['groups']:
            if r.get('detail'):
                print(f"{r['group']}: {r['detail']}")
        if result.get('report'):
            print('Report: '+result['report'])
    return 0 if result['status']=='success' else 1
