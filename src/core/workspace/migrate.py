"""Plan and apply Workspace changes by scope, preserving registered sources."""
import logging
from pathlib import Path
from time import perf_counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from multiprocessing import get_context
from collections import Counter
import json

from core.workspace.discovery import discover_lots
from core.workspace.projection import POLICY,compatible_projection_policy
from core.pipeline.progress import progress_operation
from core.semantic.source import pending_path
from core.semantic.publication import manifest

logger=logging.getLogger(__name__)


def plan_lots(workspace,runs,block=None,lot=None,*,action='update',force=False):
    """Read-only plan. A manifest identity is a hint; sync validates under lease."""
    runs=Path(runs).resolve(strict=True)
    discovered=discover_lots(runs,block)
    registered={}
    if workspace.path.is_file():
        with workspace.transaction() as db:
            registered={r['id']:dict(r) for r in db.execute("SELECT * FROM lots WHERE id NOT LIKE ':parse:%'")}
    # Registered lots remain selectable when the old artifact tree is offline.
    selected={**discovered,**{key:Path(row['artifacts']) for key,row in registered.items()}}
    selected={key:root for key,root in selected.items()
              if (block is None or key==block or key.startswith(block+'/'))
              and (lot is None or key==lot or key.rsplit('/',1)[-1]==lot
                   or (key.endswith('/artifacts') and key.rsplit('/',2)[-2]==lot))}
    if not selected:
        raise ValueError('Nessun lotto trovato nel perimetro richiesto')
    if lot is not None and len(selected)>1:
        raise ValueError('Lotto ambiguo: usa --block oppure il percorso completo')
    result=[]
    for key,root in sorted(selected.items()):
        row=registered.get(key)
        stored=json.loads(row['manifest']) if row else None
        current=None
        error=None
        try:
            if pending_path(root).exists():
                error='parsed_pending'
            elif (root/'parsed/run_manifest.json').is_file():
                current=manifest(root,'parsed')
                if not isinstance(current.get('generation'),str) or not isinstance(current.get('document_hashes'),dict):
                    raise ValueError('Manifest Parsed non valido')
        except (ValueError,OSError,TypeError):
            error='invalid_parsed'
        metrics=dict(composition_pending=0,projection_pending=0,reusable_documents=0)
        if row:
            with workspace.transaction() as db:
                metrics=workspace.projection_status(db,key,stored['document_hashes'])
        stale=bool(row and (not compatible_projection_policy(row['projection_policy']) or metrics['composition_pending'] or metrics['projection_pending']))
        parsed_state=(error or ('missing' if current is None else 'new' if stored and
                     stored['generation']!=current['generation'] else 'current'))
        if action=='import':
            operation='skip' if row else 'import' if current and not error else 'missing_parsed'
        elif action=='refresh':
            operation='refresh' if row else 'not_imported'
        elif action=='sync':
            operation=('not_imported' if not row else 'blocked' if error or current is None
                       else 'sync' if parsed_state=='new' else 'refresh' if stale or force else 'skip')
        elif row:
            operation=('blocked' if error else 'sync' if parsed_state=='new'
                       else 'refresh' if stale or force else 'skip')
        else:
            operation='import' if current and not error else 'missing_parsed'
        result.append(dict(lot=key,root=str(root),operation=operation,managed=bool(row),
                           parsed=parsed_state,projection='outdated' if stale else 'current' if row else 'missing',
                           documents=len((current or stored or {}).get('document_hashes',{})),**metrics))
    return result


def update_scope(workspace,runs,block=None,lot=None,*,action='update',workers=1,force=False,dry_run=False):
    if not 1<=workers<=32:
        raise ValueError('Workers: scegliere un valore tra 1 e 32')
    plan=plan_lots(workspace,runs,block,lot,action=action,force=force)
    if dry_run:
        return dict(plan=plan,counts=dict(Counter(r['operation'] for r in plan)),dry_run=True)
    workspace.initialize()
    report=[]
    started=perf_counter()
    pending=[r for r in plan if r['operation'] in ('import','refresh','sync')]
    logger.info('Workspace | lotti=%d | da elaborare=%d | workers=%d | db=%s',
                len(plan),len(pending),workers,workspace.path)
    pool=(ProcessPoolExecutor(max_workers=workers,mp_context=get_context('spawn'))
          if workers>1 and pending else nullcontext(None))
    with pool as executor, progress_operation('Workspace | aggiornamento lotti',total=len(plan)) as progress:
        for index,item in enumerate(plan,1):
            key,root,operation=item['lot'],Path(item['root']),item['operation']
            start=perf_counter()
            progress.set_activity(f'{key} | {operation.upper()}')
            logger.info('[%d/%d] %s | %s | documenti=%d',index,len(plan),key,operation.upper(),item['documents'])
            try:
                if operation=='import':
                    row=dict(status='imported',**workspace.import_lot(key,root,workers=workers,executor=executor))
                elif operation=='refresh':
                    row=dict(status='refreshed',**workspace.refresh(key,workers=workers,force=force,executor=executor))
                elif operation=='sync':
                    result=workspace.sync_lot(key,workers=workers,force=force,executor=executor)
                    if not result['changed'] and (force or not workspace.status(key)['projection_current'] or item['composition_pending'] or item['projection_pending']):
                        result=workspace.refresh(key,workers=workers,force=force,executor=executor)
                    row=dict(status='synced',**result)
                elif operation=='skip':
                    row=dict(status='already_current')
                else:
                    row=dict(status=operation)
            except Exception as exc:
                logger.warning('Workspace | lotto=%s | errore=%s',key,type(exc).__name__)
                logger.debug('Dettaglio errore lotto',exc_info=True)
                row=dict(status='failed',error=type(exc).__name__,detail=str(exc))
            seconds=round(perf_counter()-start,3)
            logger.info('Workspace | %s | %s | %.1fs | ricomposti=%s | riproiettati=%s | riusati=%s | pagine=%s | timbrature=%s | da revisionare=%s',
                        key,row['status'],seconds,row.get('recomposed','-'),row.get('reprojected','-'),row.get('reused','-'),row.get('pages','-'),row.get('ready_events','-'),row.get('recovery_pages','-'))
            report.append(dict(lot=key,operation=operation,seconds=seconds,parsed=item['parsed'],**row))
            progress.advance()
        counts={kind:sum(r['status']==kind for r in report) for kind in
                ('imported','refreshed','synced','already_current','missing_parsed','not_imported','blocked','failed')}
        bad=sum(counts[k] for k in ('missing_parsed','not_imported','blocked','failed'))
        status='failed' if bad==len(report) else 'partial' if bad else 'success'
        progress.finish(status=status,details=str(counts))
    return dict(status=status,counts=counts,lots=report,seconds=round(perf_counter()-started,3))


def import_block(workspace,runs,block=None,**options):
    """Compatibility entry point; the preferred CLI command is update."""
    return update_scope(workspace,runs,block,**options)
