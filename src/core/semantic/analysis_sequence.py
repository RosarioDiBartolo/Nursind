"""Opt-in Scan -> Collect -> Analyze coordinator, using existing checkpoint stages."""
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.fingerprints import file_digest, fingerprint
from core.errors import PipelineError
from core.pipeline.task_store import run_lease
from core.run_manifest import read_manifest, declared_entries
from core.semantic.analysis_pipeline import execute_block, job_status
from core.semantic.publication import manifest
from core.semantic.source import pending_path
from core.workspace.analyze_documents import BLOCKS, block_dir, read_db
from core.workspace.block_catalog import catalog_active
from core.workspace.parsed import checked_manifest
from core.workspace.store import Workspace

SCHEMA='nursind.analysis_sequence.v1'
UPSTREAM=('scan','collect_pdfs','extract_documents','parse_documents')
PUBLIC=('scan','collect_pdfs','analyze_documents')
SCOPED_PENDING={'scoped','scoped_rollback','page_reprocess_apply','page_reprocess_rollback'}
NEXT_ACTION={
    'HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS':'Riparazione/scoped admission protetta: conservare tutte le fonti AI/manuali e verificare la riassociazione prima di riprendere.',
    'HOLD_PROTECTED_SCOPED_PARSER':'Riprendere o verificare la pubblicazione scoped esplicitamente; non usare un Parse generico.',
    'HOLD_UNREADABLE_PARSER_POINTER':'Verificare il puntatore Parsed e le ricevute prima del retry.',
    'HOLD_EXISTING_PARSED_REQUIRES_EXPLICIT_REPAIR':'Il lotto ha già una generazione Parsed non verificabile: ripararla esplicitamente; non sostituirla automaticamente.',
    'HOLD_INCOMPLETE_CHECKPOINTS':'Controllare il checkpoint fallito nel report del lotto, poi riprendere la sequenza.',
    'HOLD_UPSTREAM':'Controllare la configurazione o l’errore del checkpoint; nessuna analisi di blocco finché il lotto non è verificato.',
    'NEEDS_CHECKPOINT_RESUME':'Riprendere solo le unità mancanti con il coordinatore V2; Extract usa i PDF Collect offline.'}



def want_sequence(explicit,start,end):
    """Only new opt-in syntax; legacy selection is untouched."""
    canonical=['scan' if s=='scan_documents' else s for s in explicit]
    if end=='analyze_documents':
        if explicit or start not in (None,'scan','scan_documents'):raise ValueError('Usa --through analyze_documents da scan, senza --steps aggiuntivi')
        return True
    if canonical==list(PUBLIC) and not start and not end:return True
    return False


def registry(run):
    run=Path(run).resolve()
    if run.name not in BLOCKS or not run.is_dir():raise ValueError('Blocco non supportato: occorre la migrazione del registro Analyze per nuovi nomi')
    info=read_manifest(run,'block')
    entries=declared_entries(run,info) if info else None
    if not entries:raise ValueError('Serve un manifest centrale di blocco con lotti espliciti')
    root=run.parent;workspace=root/'.workspace.sqlite'
    if not workspace.is_file():raise ValueError('Registrare prima il catalogo Workspace esplicito; non viene creato implicitamente')
    expected={f'{path.relative_to(root).as_posix()}/artifacts':dict(entry=entry,path=path/'artifacts')for path,entry in entries.items()}
    return run,root,workspace,info,expected


def assert_catalog(db,run,root,info,expected):
    if not catalog_active(db):raise ValueError('Catalogo Workspace non attivato')
    block=db.execute('SELECT id,scope,name FROM catalog_blocks WHERE scope=?',(run.name,)).fetchone()
    if not block or block['id']!=info['id'] or block['name']!=info['name']:raise ValueError('Identita del blocco non coincide con il catalogo')
    actual={r['workspace_lot']:dict(r)for r in db.execute('SELECT id,scope,name,workspace_lot FROM catalog_lots WHERE block_id=?',(block['id'],))}
    if set(expected)!=set(actual):raise ValueError('Manifest e catalogo lotti non coincidono')
    for lot,value in expected.items():
        entry=value['entry'];a=actual[lot]
        if a['id']!=entry['id'] or a['name']!=entry['name'] or a['scope']!=lot.removesuffix('/artifacts') or value['path'].resolve()!=root/lot:
            raise ValueError(f'Identita del lotto non coincide con il catalogo: {lot}')
    active={r[0]for r in db.execute('SELECT id FROM lots WHERE id LIKE ?',(run.name+'/%',))}
    if active-set(expected):raise ValueError('Lotti Workspace fuori dalla dichiarazione del blocco')


def lot_receipt(db,workspace,root,lot):
    """Current manifest/checkpoint/projection inventory, no duplicate extraction/hash scan."""
    artifacts=root/lot;info=manifest(artifacts,'parsed')
    if info.get('storage')!='sqlite':raise ValueError('parsed non migrato')
    stored=checked_manifest(artifacts,db,lot,info)
    if info!=stored or not stored.get('document_hashes'):raise ValueError('puntatore o inventario Parsed non valido')
    Workspace(workspace)._require_projection(db,lot)
    docs={r[0]for r in db.execute('SELECT id FROM documents WHERE lot=?',(lot,))}
    if docs!=set(stored['document_hashes']):raise ValueError('inventario Parsed non coincide')
    for table,other,key,col in (('pages','detail_projection','ref','ref'),('documents','document_projection','id','doc')):
        count=db.execute(f'SELECT COUNT(*) FROM {table} p LEFT JOIN {other} d ON p.lot=d.lot AND p.{key}=d.{col} WHERE p.lot=? AND d.lot IS NULL',(lot,)).fetchone()[0]
        if count:raise ValueError('proiezione incompleta')
    pages=db.execute('SELECT COUNT(*) FROM pages WHERE lot=?',(lot,)).fetchone()[0]
    return dict(pages=pages,documents=len(docs),generation=stored['generation'],manifest_sha256=fingerprint(stored),extract_inventory=stored['extract_inventory'])


def guarded_input(db,root,lot):
    """Never retry old protected source work through a generic sequence."""
    artifacts=root/lot
    if db.execute('SELECT 1 FROM sources WHERE lot=? LIMIT 1',(lot,)).fetchone() or db.execute('SELECT 1 FROM detached_sources WHERE lot=? LIMIT 1',(lot,)).fetchone():
        return 'HOLD_PRIOR_INTEGRATIONS_REQUIRE_PROTECTED_REPROCESS'
    p=artifacts/'parsed/run_manifest.json';pending=pending_path(artifacts)
    try:
        if p.is_file() and json.loads(p.read_bytes()).get('scoped_parser'):return 'HOLD_PROTECTED_SCOPED_PARSER'
        if pending.is_file() and json.loads(pending.read_bytes()).get('phase') in SCOPED_PENDING:return 'HOLD_PROTECTED_SCOPED_PARSER'
    except (OSError,ValueError,TypeError):return 'HOLD_UNREADABLE_PARSER_POINTER'
    active=db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()
    try:
        if active and json.loads(active[0]).get('generation'):return 'HOLD_EXISTING_PARSED_REQUIRES_EXPLICIT_REPAIR'
    except (ValueError,TypeError):return 'HOLD_UNREADABLE_PARSER_POINTER'
    return None


def plan_sequence(run):
    run,root,workspace,info,expected=registry(run);items=[]
    with closing(read_db(workspace)) as db:
        db.execute('BEGIN');revision=Workspace._revision(db);assert_catalog(db,run,root,info,expected)
        for lot in sorted(expected):
            try:
                proof=lot_receipt(db,workspace,root,lot);item=dict(lot=lot,action='REUSE_SEALED',status='OK',receipt=proof)
            except (ValueError,KeyError,OSError) as exc:
                reason=guarded_input(db,root,lot)
                item=dict(lot=lot,action='HOLD' if reason else 'RESUME_UPSTREAM',status=reason or 'NEEDS_CHECKPOINT_RESUME',detail=type(exc).__name__,next_action=NEXT_ACTION[reason or 'NEEDS_CHECKPOINT_RESUME'])
            items.append(item)
    return dict(schema=SCHEMA,block=run.name,runs_root=root,workspace=workspace,snapshot_revision=revision,steps=list(PUBLIC),internal_checkpoint_steps=list(UPSTREAM),lots=items,pages=sum(x.get('receipt',{}).get('pages',0)for x in items),composition='NOT_SCHEDULED',publication='none')


def prepare_config(path):
    from core.config import load_lot_config
    config=load_lot_config(path.parent)
    if config.paths.pipeline_root!=path:raise ValueError('Percorso artifacts non canonico')
    ex=config.step('extract_documents');parser=config.step('extract_events')
    if any(ex.get(k) for k in ('reprocess_included','reprocess_excluded','reprocess_pages','file_ids','limit')) or not ex.get('task_engine',True) or parser.get('only_incomplete_pages'):
        raise ValueError('Rimuovere retry/refresh OCR e selezioni parziali esplicite prima della sequenza Analyze')
    return config


def completed_subset(report,expected):
    outcomes=report.get('outcomes') if isinstance(report,dict) else None
    if not isinstance(outcomes,list) or [x.get('step') for x in outcomes]!=list(expected):return False
    return all(x.get('action')=='reuse' or (x.get('action')=='run' and x.get('status')=='ok')for x in outcomes)


def run_upstream(config,verbose,guard=None):
    from core.semantic.pipeline import run
    # Collect has already acquired source bytes; use the existing offline
    # Extract entry point so Analyze cannot fetch the same PDFs again.
    outcomes=[]
    for steps,offline in ((('scan','collect_pdfs'),False),(('extract_documents',),True),(('parse_documents',),False)):
        reason=guard() if guard else None
        if reason:
            outcomes.append(dict(step=steps[0],action='hold',status='warning',reason=reason));break
        report=run(config,list(steps),verbose,mode=ExecutionMode.RESUME,offline=offline,ocr_recovery=False)
        outcomes.extend(report.get('outcomes',[]))
        if not completed_subset(report,steps):break
    return dict(steps=list(UPSTREAM),outcomes=outcomes)


def completed_upstream(report):
    return completed_subset(report,UPSTREAM)


def validate_analysis_options(options):
    census=options.get('census');digest=options.get('census_sha')
    if bool(census)!=bool(digest) or (census and file_digest(census)!=digest):raise ValueError('Census o digest Analyze non valido')
    for k,lo,hi in (('max_regions',0,100),('max_iterations',1,10),('recovery_pages',1,400),('recovery_seconds',0.001,3600)):
        value=options.get(k)
        if value is not None and not lo<=value<=hi:raise ValueError('Budget Analyze non valido')
    if any(options.get(k) is not None and options[k]<=0 for k in ('max_pages','max_seconds')):raise ValueError('Budget Analyze non valido')


def sequence(run,*,dry_run=False,resume=False,new_job=False,verbose=False,progress_fn=None,**analysis_options):
    """A complete sealed lot is reused. Only pending, unprotected lots resume."""
    validate_analysis_options(analysis_options)
    start=monotonic();plan=plan_sequence(run);root=plan['runs_root'];block=plan['block'];workspace=plan['workspace'];home=block_dir(root,block)
    existing=job_status(root,block)
    def output(status,**details):
        return dict(**{**plan,'runs_root':str(root),'workspace':str(workspace),'status':status,'seconds':round(monotonic()-start,2),**details})
    pending=[x for x in plan['lots'] if x['action']=='RESUME_UPSTREAM'];held=[x for x in plan['lots'] if x['action']=='HOLD']
    if dry_run:
        return output('DRY_RUN',existing_analysis_job=existing['job_id']if existing else None,requires_new_analysis_job=bool(pending and existing and not new_job),analysis='PLANNED_AFTER_ALL_CHECKPOINTS_VERIFIED')
    if pending and existing and not new_job:return output('HOLD_NEW_ANALYSIS_JOB_REQUIRED',analysis='NOT_STARTED')
    # Coordinate concurrent launches. The Analyze lease additionally prevents a
    # running frozen job from overlapping upstream writes; release it before
    # execute_block acquires its own lease. Both are diagnostic lock files.
    with run_lease(home/'sequence.lock'):
        if pending:
            with run_lease(home/'analysis.lock'):
                plan=plan_sequence(run)
                existing=job_status(root,block)
                pending=[x for x in plan['lots']if x['action']=='RESUME_UPSTREAM'];held=[x for x in plan['lots']if x['action']=='HOLD']
                if pending and existing and not new_job:return output('HOLD_NEW_ANALYSIS_JOB_REQUIRED',analysis='NOT_STARTED')
                for item in pending:
                    lot=item['lot'];path=root/lot
                    try:
                        # Recheck source guard immediately before running a lot.
                        with closing(read_db(workspace)) as db:
                            db.execute('BEGIN');reason=guarded_input(db,root,lot)
                        if reason:
                            item.update(action='HOLD',status=reason,next_action=NEXT_ACTION[reason]);held.append(item);continue
                        config=prepare_config(path)
                        def guard():
                            with closing(read_db(workspace)) as db:
                                db.execute('BEGIN');return guarded_input(db,root,lot)
                        report=run_upstream(config,verbose,guard=guard);item['checkpoint_report']=report
                        if any(x.get('status')=='interrupted'for x in report.get('outcomes',[])):
                            item.update(status='INTERRUPTED');return output('PAUSED_UPSTREAM',analysis='NOT_STARTED')
                        if not completed_upstream(report):
                            guard_reason=next((x.get('reason') for x in report.get('outcomes',[]) if x.get('action')=='hold'),None)
                            status=guard_reason or 'HOLD_INCOMPLETE_CHECKPOINTS'
                            item.update(status=status,next_action=NEXT_ACTION.get(status,NEXT_ACTION['HOLD_INCOMPLETE_CHECKPOINTS']));held.append(item);continue
                        with closing(read_db(workspace)) as db:
                            db.execute('BEGIN');receipt=lot_receipt(db,workspace,root,lot)
                        item.update(status='OK',receipt=receipt)
                    except KeyboardInterrupt:
                        item.update(status='INTERRUPTED');return output('PAUSED_UPSTREAM',analysis='NOT_STARTED')
                    except (PipelineError,ValueError,OSError,RuntimeError,KeyError) as exc:
                        item.update(status='HOLD_UPSTREAM',detail=type(exc).__name__,next_action=NEXT_ACTION['HOLD_UPSTREAM']);held.append(item)
        if held or any(x['status']!='OK'for x in plan['lots']):return output('HOLD_UPSTREAM',analysis='NOT_STARTED')
        # execute_block verifies the whole catalog/snapshot again, binds every
        # page exactly, and never schedules a delivery Composition publication.
        existing=job_status(root,block)
        analyzed=execute_block(run,resume=bool(existing and not new_job),new_job=new_job,progress_fn=progress_fn,**analysis_options)
        return output(analyzed['status'],analysis=analyzed,pages=analyzed['pages'])
