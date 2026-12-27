"""Block-level Analyze entry over sealed V2 Extract/Parsed, without running legacy stages."""
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.pipeline.fingerprints import file_digest, fingerprint
from core.run_manifest import select_lots
from core.workspace.analyze_documents import BLOCKS, block_dir, execute, policy_identity, read_db, latest
from core.workspace.store import Workspace
from core.workspace.parsed import checked_manifest
from core.semantic.publication import manifest

STEP='analyze_documents'
SCHEMA='nursind.analysis_pipeline.v1'
DEFAULT_MAX_NEW=100
DEFAULT_RECOVERY_SECONDS=180
DEFAULT_RECOVERY_PAGES=100


def combined_receipts(*, block,runs_root,revision):
    """Both immutable evidence producers, with dedup by receipt seal."""
    from core.workspace.analysis_recovery import iter_recovery_receipts
    from core.workspace.analysis_request_recovery import iter_request_recovery_receipts
    seen=set()
    for reader in (iter_recovery_receipts,iter_request_recovery_receipts):
        for receipt in reader(block=block,runs_root=runs_root,revision=revision):
            seal=receipt['receipt_sha256']
            if seal not in seen:
                seen.add(seal);yield receipt


def preflight(run):
    """Fail closed if published extraction or parsing is stale; never schedule them."""
    run=Path(run).resolve()
    if run.name not in BLOCKS or not run.is_dir():raise ValueError('Analyze richiede una directory di blocco Workspace supportata')
    block=run.name;root=run.parent;workspace=root/'.workspace.sqlite'
    if not workspace.is_file():raise ValueError('Workspace SQLite non disponibile')
    declared=select_lots(run,None)
    expected={Path(x).resolve().relative_to(root).as_posix() for x in declared.values()}
    if not expected or any(not lot.startswith(block+'/') for lot in expected):raise ValueError('Manifest di blocco non valido')
    result=[]
    with closing(read_db(workspace)) as db:
        db.execute('BEGIN');revision=Workspace._revision(db)
        rows=db.execute('''SELECT c.workspace_lot FROM catalog_lots c JOIN catalog_blocks b ON c.block_id=b.id WHERE b.scope=?''',(block,)).fetchall()
        registered={x[0] for x in rows}
        workspace_lots={x[0]for x in db.execute('SELECT id FROM lots WHERE id LIKE ?',(block+'/%',))}
        if registered!=expected or workspace_lots!=expected:raise ValueError('Catalogo, manifest e Workspace non corrispondono')
        ws=Workspace(workspace)
        for lot in sorted(expected):
            artifacts=root/lot;info=manifest(artifacts,'parsed')
            if info.get('storage')!='sqlite':raise ValueError(f'Parsed non migrato: {lot}')
            stored=checked_manifest(artifacts,db,lot,info)
            if info!=stored:raise ValueError(f'Puntatore Parsed non esatto: {lot}')
            if not stored.get('document_hashes'):raise ValueError(f'Parsed privo di documenti: {lot}')
            ws._require_projection(db,lot)
            docs={r[0]for r in db.execute('SELECT id FROM documents WHERE lot=?',(lot,))}
            if docs!=set(stored['document_hashes']):raise ValueError(f'Inventario Parsed diverge: {lot}')
            for table,other in (('pages','detail_projection'),('documents','document_projection')):
                key='ref' if table=='pages' else 'id';col='ref' if table=='pages' else 'doc'
                count=db.execute(f'SELECT COUNT(*) FROM {table} p LEFT JOIN {other} d ON p.lot=d.lot AND p.{key}=d.{col} WHERE p.lot=? AND d.lot IS NULL',(lot,)).fetchone()[0]
                if count:raise ValueError(f'Proiezione incompleta: {lot}/{other}')
            count=db.execute('SELECT COUNT(*) FROM pages WHERE lot=?',(lot,)).fetchone()[0]
            result.append(dict(lot=lot,pages=count,documents=len(docs),parsed_generation=stored['generation'],manifest_sha256=fingerprint(stored),extract_inventory=stored['extract_inventory']))
    return dict(schema=SCHEMA,block=block,runs_root=root,workspace=workspace,snapshot_revision=revision,lot_receipts=result,pages=sum(x['pages']for x in result),status='VERIFIED_ACTIVE_INPUTS',validation='manifest_and_checkpoint_receipts_and_projection_inventory; exact page binding during analysis; not a new Extract or Parse')


def job_status(root,block):
    path=block_dir(root,block)/'analysis.sqlite'
    if not path.is_file():return None
    with closing(read_db(path)) as db:
        row=latest(db,block)
        return dict(row) if row else None


def resolve_census(root,existing,new_job,census,census_sha):
    """Resume a known sealed historical census without hard-coded run paths."""
    if existing is None or new_job:return census,census_sha
    expected=json.loads(existing['summary_json']).get('census_sha256')
    if expected and census is None:
        choices=sorted((Path(root)/'diagnostics').glob('expected-punch-full-census-*/rev*/census.sqlite'))
        # Bounded deterministic lookup, never recursively hunt arbitrary files.
        for path in choices[-16:]:
            if path.resolve().is_relative_to(Path(root).resolve()) and file_digest(path)==expected:
                return path,expected
    if expected!=census_sha:
        raise ValueError('Il job esistente richiede lo stesso census sigillato (per una nuova analisi usa --analysis-new-job)')
    return census,census_sha


def choose_adapter(existing,new_job):
    from core.workspace.analysis_expectations import evaluate_page
    from core.workspace.analysis_recovery import iter_recovery_receipts
    try:
        from core.workspace.analysis_request_recovery import run_bounded, iter_request_recovery_receipts
        if not callable(iter_request_recovery_receipts):raise ImportError('receipt adapter unavailable')
    except ImportError:
        run_bounded=None
    if existing and not new_job:
        # Never relabel a historical job with a new adapter policy.
        if existing['policy_sha']==policy_identity(evaluate_page,iter_recovery_receipts):
            return evaluate_page,iter_recovery_receipts,run_bounded,'LEGACY_RECEIPT_POLICY'
        if run_bounded and existing['policy_sha']==policy_identity(evaluate_page,combined_receipts):
            return evaluate_page,combined_receipts,run_bounded,'GENERAL_RECEIPT_POLICY'
        raise ValueError('Policy del job diversa: conserva il job precedente e usa --analysis-new-job solo se vuoi una nuova analisi')
    if run_bounded:return evaluate_page,combined_receipts,run_bounded,'GENERAL_RECEIPT_POLICY'
    return evaluate_page,iter_recovery_receipts,None,'LEGACY_RECEIPT_POLICY'


def run_reanalysis(workspace,root,block,job_id,*,max_pages,max_seconds):
    from core.workspace.analysis_reanalysis_bridge import execute as bridge
    return bridge(workspace,root,block,job_id=job_id,max_pages=max_pages,max_seconds=max_seconds)


def execute_block(run, *, dry_run=False, resume=False, new_job=False,census=None,census_sha=None,max_pages=None,max_seconds=None,max_iterations=3,max_regions=DEFAULT_MAX_NEW,recovery_seconds=DEFAULT_RECOVERY_SECONDS,recovery_pages=DEFAULT_RECOVERY_PAGES,progress_fn=None):
    if bool(census)!=bool(census_sha):raise ValueError('Specificare insieme --analysis-census e --analysis-census-sha')
    if census and file_digest(census)!=census_sha:raise ValueError('Census non corrisponde al digest dichiarato')
    if resume and new_job:raise ValueError('Scegli --resume oppure --analysis-new-job')
    if not 0<=max_regions<=100 or not 0<recovery_seconds<=3600 or not 1<=recovery_pages<=400 or not 1<=max_iterations<=10 or (max_pages is not None and max_pages<1) or (max_seconds is not None and max_seconds<=0):raise ValueError('Budget Analyze non valido')
    checked=preflight(run);root=checked['runs_root'];workspace=checked['workspace'];block=checked['block'];existing=job_status(root,block)
    if resume and existing is None:raise ValueError('Nessuna analisi precedente da riprendere')
    census,census_sha=resolve_census(root,existing,new_job,census,census_sha)
    evaluator,adapter,recover,receipt_policy=choose_adapter(existing,new_job)
    summary={**checked,'runs_root':str(root),'workspace':str(workspace),'step':STEP,'publication':'none','ocr':'local_roi_only','census_provided':bool(census),'receipt_policy':receipt_policy,'recovery_budget':dict(max_regions=max_regions,max_seconds=recovery_seconds,max_pages=recovery_pages),'existing_job_id':existing['job_id']if existing else None}
    if dry_run:
        summary.update(status='DRY_RUN',recovery_available=recover is not None,canonical_changes=0)
        return summary
    start=monotonic();opts=dict(evaluator=evaluator,receipt_adapter=adapter,census_path=census,census_sha=census_sha,max_iterations=max_iterations,progress_fn=progress_fn)
    first=execute(workspace,root,block,resume=bool(existing and not new_job),new_job=new_job,max_pages=max_pages,max_seconds=max_seconds,**opts)
    summary['analysis']=first
    # The analyzer deliberately uses PAUSED_BUDGET for both a requested limit
    # and Ctrl+C. Never start a new OCR worker after either; --resume continues.
    if first['status'] in ('ERROR','PAUSED_BUDGET') or first.get('pending'):
        summary.update(status=first['status'],recovery={'status':'DEFERRED_UNTIL_ANALYSIS_COMPLETE','publication':'none'},receipt_ingestion='DEFERRED',canonical_changes=0,seconds=round(monotonic()-start,2));return summary
    if max_regions==0:
        recovery={'status':'DISABLED_BY_BUDGET','publication':'none'}
    elif recover is None:
        recovery={'status':'HOLD_GENERAL_ADAPTER_UNAVAILABLE','publication':'none'}
    else:
        try:
            recovery=recover(workspace,root,block,block_dir(root,block)/'analysis.sqlite',first['job_id'],max_new=max_regions,max_seconds=recovery_seconds,max_pages=recovery_pages,execute=True)
        except (ValueError,OSError,RuntimeError) as exc:
            recovery={'status':'HOLD_REGIONAL_RECOVERY','reason':type(exc).__name__,'publication':'none'}
    summary['recovery']=recovery
    # Legacy sealed jobs can be used as evidence by the new recovery runner, but
    # cannot silently ingest an adapter outside their original policy. Keep receipts
    # discoverable for explicit reanalysis. In a future job both producers are wired.
    if receipt_policy=='GENERAL_RECEIPT_POLICY' and not first['pending'] and max_regions and recover is not None and not str(recovery.get('status','')).startswith('HOLD'):
        final=execute(workspace,root,block,resume=True,max_pages=2*max_regions,max_seconds=recovery_seconds,**opts)
        summary['analysis']=final
        summary['receipt_ingestion']='REFRESHED_TARGET_PAGES_ONLY'
    elif receipt_policy=='LEGACY_RECEIPT_POLICY' and max_regions and recover is not None:
        summary['receipt_ingestion']='SEPARATE_RECEIPTS_LEGACY_POLICY_NOT_MUTATED'
    else:
        summary['receipt_ingestion']='DEFERRED_UNTIL_PENDING_ANALYSIS_COMPLETES' if first['pending'] else 'NO_NEW_RECOVERY'
    # New append-only ledger is independent of the original job policy. In
    # particular older jobs can use verified new regional receipts without
    # rewriting the original iteration or adapting its historical seal.
    if summary['analysis']['status'] not in ('ERROR','PAUSED_BUDGET'):
        try:
            summary['reanalysis']=run_reanalysis(workspace,root,block,first['job_id'],max_pages=max(recovery_pages,2*max_regions),max_seconds=recovery_seconds)
        except (ValueError,OSError,RuntimeError) as exc:
            summary['reanalysis']={'status':'HOLD_REANALYSIS','reason':type(exc).__name__,'publication':'none'}
    else:summary['reanalysis']={'status':'DEFERRED','publication':'none'}
    summary.update(status=summary['analysis']['status'],seconds=round(monotonic()-start,2),canonical_changes=0)
    return summary
