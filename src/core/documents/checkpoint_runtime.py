"""S1 adapter for the document coordinator; page OCR remains in its existing DAG."""
from dataclasses import replace
from contextlib import closing
from pathlib import Path
import json
from threading import Event
import logging
import sqlite3

from core.documents.acquisition import DiskAcquisition
from core.documents.offline_sources import OfflineSources, resolve_collected
from core.documents.versioning import compatible_document
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import file_digest
from core.pipeline.stage_monitor import monitor_stage

from core.documents.pdf_sources import source_store
from core.drive.scan.inventory import extract_plan, initialize, location, publish, read_inventory, snapshot
from core.drive.io_json import load_json
from core.drive.index import MapIndex
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey, invalidate
from core.workspace.store import Workspace
from core.documents.runtime import run_extraction

logger = logging.getLogger(__name__)
STEP = 'extract_documents'
PUBLICATION = WorkKey(STEP, '@inventory')


def document_receipt(root, file_id, relative, inventory_item=None, *, collected=None):
    """Resolve an Extract result only via the authoritative assignment and hash."""
    directory = (Path(root) / 'documents').resolve()
    document = (directory / relative).resolve()
    if not document.is_relative_to(directory):
        raise ValueError('Unsafe document reference')
    payload = load_json(str(document))
    metadata = payload['extraction']
    if payload['source']['file_id'] != file_id or metadata.get('page_errors') or metadata.get('completeness') == 'partial':
        raise ValueError('Incomplete Extract result')
    digest = metadata.get('source_sha256')
    pdf = source_store(root).resolve(digest)
    source_revision = metadata.get('source_revision')
    current_revision = (inventory_item or {}).get('source_revision')
    if current_revision and current_revision != source_revision:
        # A current, hash-verified Collect receipt can rebind a byte-identical
        # PDF without changing the original OCR artifact or its provenance.
        if collected != (digest, pdf, current_revision) or pdf is None:
            raise ValueError('Extract source revision mismatch')
        source_revision = current_revision
    pages = payload['document']['page_count']
    if pdf is None or pages < 1 or len(payload['layout']['pages']) != pages:
        raise ValueError('Missing PDF or incomplete page inventory')
    return dict(file_id=file_id, source_revision=source_revision, source_sha256=digest,
                artifact_source_revision=metadata.get('source_revision'),
                doc_json=relative, pages=pages, ocr_version=metadata.get('signature'),
                ocr_versions=sorted({str(p.get('ocr_provenance',{}).get('implementation_signature'))
                                     for p in metadata.get('pages',[]) if p.get('ocr_provenance')})), [document,pdf]



def recover_document(root, file_id, relative, item, acquisition, *, collected=None, verify_legacy=None):
    """Recover a published document's PDF independently of OCR runtime/preflight."""
    directory = Path(root) / 'documents'
    doc = {**item, 'file_id':file_id}
    if collected is not None and item.get('source_revision'):
        digest, _, revision = collected
        if item['source_revision'] != revision:
            raise ValueError('Collect source revision mismatch')
        payload = compatible_document(directory, relative, doc, source_sha256=digest, indexed=True, allow_relocated=True,
                                      verify_legacy=verify_legacy)
        return bool(payload and payload['extraction'].get('source_sha256') == digest)
    payload = compatible_document(directory, relative, doc, source_revision=item.get('source_revision'), indexed=True)
    if payload is None and not item.get('source_revision'):
        raw = load_json(str(directory / relative))
        expected = raw.get('extraction', {}).get('source_sha256')
        if expected:
            payload = compatible_document(directory,relative,doc,source_sha256=expected,indexed=True)
    if payload is None:
        return False
    expected = payload['extraction'].get('source_sha256')
    if not expected:
        return False
    if item.get('local') and Path(item.get('drive_path') or '').is_file() and file_digest(item['drive_path']) != expected:
        return False
    if not acquisition.sources.resolve(expected) and not item.get('local') and acquisition.creds is None:
        from core.drive.auth_service import load_creds
        acquisition.creds=load_creds()
    acquisition.recover(doc, expected)
    return True


def run_checkpoint_extract(config, verbose=False, *, mode=ExecutionMode.RESUME, offline=False):
    from core.pipeline.steps import build_extract_documents_options
    root=config.paths.pipeline_root
    path,lot=location(root)
    options=build_extract_documents_options(config,verbose)
    if not options.task_engine:
        raise ValueError('Workspace extraction requires the persistent task engine')
    ws=Workspace(path)
    with ws.checkpoints(lot, recover_steps=(STEP,)) as cp, monitor_stage(STEP, lot, root) as (monitor, operation):
        inputs = OfflineSources(cp, root) if offline else None
        report = _extract(config, options, mode, root, lot, ws, cp, monitor, inputs)
        if offline:
            with cp.transaction() as db:
                pending = db.execute("""SELECT count(*) FROM checkpoint_units
                    WHERE lot=? AND step=? AND unit<>? AND state NOT IN ('completed','retired')""",
                    (lot, STEP, PUBLICATION.unit)).fetchone()[0]
            report = inputs.finish(report, pending=pending)
        report["progress"] = str(monitor.path)
        operation.finish(status=monitor.finish(report))
        return report


def _extract(config, options, mode, root, lot, ws, cp, monitor, inputs):
    with cp.transaction() as db:
        initialize(db)
        if mode==ExecutionMode.RESUME and not (options.reprocess_included or options.reprocess_excluded or options.reprocess_pages):
            active=db.execute('SELECT root_id,complete FROM scan_inventory WHERE lot=?',(lot,)).fetchone()
            counts=db.execute('SELECT state,count(*) FROM checkpoint_units WHERE lot=? AND step=? GROUP BY state',(lot,STEP)).fetchall()
            if active and tuple(active)==(config.drive_root_id,1) and counts and all(state in ('completed','retired') for state,_ in counts):
                completed = _covered(db, lot)
                if inputs:
                    inputs.reused = completed
                monitor.plan(0, completed, completed)
                return {'status':'ok','stats':{'reused':completed}}
        inventory=snapshot(db,lot)
        planned=db.execute('SELECT 1 FROM checkpoint_units WHERE lot=? AND step=? LIMIT 1',(lot,STEP)).fetchone()
    if inventory is None:
        inventory=read_inventory(root)
        with cp.transaction() as db:
            publish(db,lot,inventory)
            extract_plan(db,lot,inventory)
    elif not planned:
        with cp.transaction() as db:
            extract_plan(db,lot,inventory)
    if inventory['root_id'] != config.drive_root_id:
        raise ValueError('Scan root differs from configuration')
    if mode != ExecutionMode.RESUME:
        monitor.phase_changed("verifica checkpoint")
        def compatible(db, key, result):
            if key == PUBLICATION:
                return True
            digest, _, revision = inputs.resolve(db, key, inventory)
            return (digest == result['source_sha256']
                    and (result.get('source_revision') or digest) == revision)

        cp.verify(STEP, validate_result=compatible if inputs else None)
    # Explicit OCR refresh is separate from source refresh. Normal Resume never audits completed JSONs.
    explicit=set(options.file_ids or options.reprocess_pages)
    if options.reprocess_included or options.reprocess_excluded or options.reprocess_pages:
        cp.invalidate([WorkKey(STEP,key) for key in (explicit or set(inventory['included']))]+[PUBLICATION])
    # Refresh invoked directly must not use a stale source inventory.
    # Scan is the authoritative revision discovery stage.
    if mode == ExecutionMode.REFRESH and not inputs:
        with cp.transaction() as db:
            rows=db.execute("SELECT unit,result FROM checkpoint_units WHERE lot=? AND step=? AND state='completed' AND unit<>?",(lot,STEP,PUBLICATION.unit)).fetchall()
        changed=[]
        for key,raw in rows:
            item=inventory['included'].get(key,{})
            path=Path(item.get('drive_path') or '')
            if item.get('local') and path.is_file() and file_digest(path)!=json.loads(raw)['result']['source_sha256']:
                changed.append(WorkKey(STEP,key))
        if changed:
            cp.invalidate(changed+[PUBLICATION])
    with cp.transaction() as db:
        pending=db.execute("SELECT 1 FROM checkpoint_units WHERE lot=? AND step=? AND unit<>? AND state NOT IN ('completed','retired') LIMIT 1",(lot,STEP,PUBLICATION.unit)).fetchone()
        if pending:
            state=db.execute("SELECT state FROM checkpoint_units WHERE lot=? AND step=? AND unit=?",(lot,STEP,PUBLICATION.unit)).fetchone()
            if state and state[0]=="completed":
                invalidate(db,lot,[PUBLICATION])
    claims=cp.claim(STEP,limit=max(1,len(inventory['included'])+1))
    by_id={c.key.unit:c for c in claims if c.key!=PUBLICATION}
    public=next((c for c in claims if c.key==PUBLICATION),None)
    selected=set(by_id)
    if explicit:
        selected &= explicit
    if options.limit:
        selected=set(sorted(selected)[:options.limit])
    with cp.transaction() as db:
        covered = _covered(db, lot)
    monitor.plan(len(selected), len(inventory["included"]), covered,
                 io=options.download_workers or options.workers,
                 cpu=min(options.extract_workers or options.workers, options.max_in_flight or options.workers))
    if inputs:
        inputs.reused = covered
        monitor.phase_changed("verifica PDF offline")
        monitor.update(retry=sum(by_id[key].retry for key in selected))
        selected = inputs.select(by_id, selected, inventory, monitor)
    if not claims:
        status=ws.checkpoint_status(lot)['steps'].get(STEP,{})
        good=sum(status.values())==status.get('completed',0)+status.get('retired',0)
        return {'status':'ok' if good else 'warning','stats':{'reused':status.get('completed',0)}}
    # Unselected pending claims are interrupted (do not burn retry budget).
    with cp.transaction() as db:
        for key,claim in by_id.items():
            if inputs and key in inputs.blocked:
                cp._checked_update(db, claim, "state='pending',error=?", (inputs.blocked[key],))
            elif key not in selected:
                cp._checked_update(db,claim,"state='interrupted'",())
    included=MapIndex.load_index(str(config.paths.documents_included_index))
    excluded=MapIndex.load_index(str(config.paths.documents_excluded_index))
    if not inputs:
        monitor.phase_changed("recupero sorgenti")
    recovered=set()
    from core.documents.legacy_parser_receipt import legacy_parser_validator
    verify_legacy = legacy_parser_validator(root)
    acq=DiskAcquisition(Path(options.out)/'.tasks/sources',None,Event(),out=options.out)
    try:
        if not inputs and not (options.reprocess_included or options.reprocess_pages or options.reprocess_excluded):
            for key in track_progress(sorted(selected),total=len(selected),stage='Adopt Extract sources'):
                monitor.update(retry=by_id[key].retry)
                old=included.files.get(key)
                if not old or not old.outputs or not old.outputs.doc_json:
                    continue
                try:
                    collected = None
                    with monitor.processing(key, wait="verifica sorgente"):
                        # Do not infer sameness from an old revision or from a
                        # cached file alone: verify the current Collect binding.
                        try:
                            with closing(sqlite3.connect(cp.path.as_uri()+'?mode=ro', uri=True)) as db:
                                collected = resolve_collected(cp,acq.sources,db,by_id[key].key,inventory)
                        except (OSError,ValueError,TypeError,KeyError):
                            pass
                        reused = recover_document(root,key,old.outputs.doc_json,inventory['included'][key],acq,
                                                  collected=collected, verify_legacy=verify_legacy)
                    if reused:
                        result,artifacts=document_receipt(root,key,old.outputs.doc_json,inventory['included'][key],
                                                         collected=collected)
                        cp.confirm(by_id[key],result,artifacts=artifacts)
                        recovered.add(key)
                        monitor.update(pages={"reused": result["pages"]})
                        monitor.document(key, "reused", available=1)
                except Exception:
                    # A source bound to a successful historical OCR must not
                    # silently be rebound after a failed recovery.
                    cp.fail(by_id[key],'source_recovery_failed')
                    recovered.add(key)
                    monitor.document(key, 'failed')
    finally:
        acq.clean_remote()
    if not inputs and (options.reprocess_included or options.reprocess_pages or options.reprocess_excluded):
        monitor.update(retry=sum(by_id[key].retry for key in selected))
    selected-=recovered
    membership=set(inventory['included'])
    reconciled=(set(included.files)|set(excluded.files)) == membership
    if selected or not reconciled or not config.paths.documents_included_index.is_file() or not config.paths.documents_excluded_index.is_file():
        report=run_extraction(replace(options,file_ids=tuple(sorted(selected)),limit=0,
                                      workspace_inventory=True,reconcile_only=not selected,
                                      reprocess_pages={k:v for k,v in options.reprocess_pages.items() if k in selected}),
                              configure_logging=False,return_report=True,monitor=monitor,
                              collected=inputs.sources if inputs else None)
        included=MapIndex.load_index(str(config.paths.documents_included_index),strict=True)
    else:
        report={'status':'ok','stats':{'documents_reused':len(recovered),'pages_executed':0,'ocr_pages_executed':0}}
    monitor.phase_changed("pubblicazione ricevute")
    failed_ids={item.get('file_id') or (item.get('doc') or {}).get('file_id')
                for item in report.get('items',[]) if item.get('status')!='success'}
    for key in selected:
        try:
            if key in failed_ids:
                raise ValueError('Extract attempt failed')
            item=included.files[key]
            result,artifacts=document_receipt(root,key,item.outputs.doc_json,inventory['included'][key])
            if inputs and (result['source_sha256'], artifacts[1], result['source_revision']) != inputs.sources[key]:
                raise ValueError('Extract source differs from Collect')
            cp.confirm(by_id[key],result,artifacts=artifacts)
            monitor.document(key, monitor.document_outcomes.get(key, "skipped"), available=1)
        except (OSError,ValueError,TypeError,AttributeError,KeyError):
            if report['status']=='interrupted':
                with cp.transaction() as db:
                    cp._checked_update(db,by_id[key],"state='interrupted'",())
            else:
                cp.fail(by_id[key],'extract_result_unavailable')
                outcome = monitor.document_outcomes.get(key)
                monitor.document(key, outcome if outcome in {"partial", "skipped"} else "failed")
    if public:
        remaining=ws.checkpoint_status(lot)['steps'].get(STEP,{})
        pending=sum(remaining.values())-remaining.get('completed',0)-remaining.get('retired',0)
        if pending==1 and report['status']=='ok':
            cp.confirm(public,{'manifest':str(config.paths.documents_included_index)},
                       artifacts=[config.paths.documents_included_index,config.paths.documents_excluded_index])
        else:
            with cp.transaction() as db:
                cp._checked_update(db,public,"state='interrupted'",())
    states=ws.checkpoint_status(lot)['steps'].get(STEP,{})
    complete=sum(states.values())==states.get('completed',0)+states.get('retired',0)
    if not complete and report['status']=='ok':
        report['status']='warning'
    return report


def _covered(db, lot):
    return db.execute(
        "SELECT count(*) FROM checkpoint_units WHERE lot=? AND step=? AND state='completed' AND unit<>?",
        (lot, STEP, PUBLICATION.unit),
    ).fetchone()[0]


def resolve_document(root, file_id):
    """S3 resolver: read the completed assignment receipt without scanning OCR JSONs."""
    import sqlite3
    from contextlib import closing
    path,lot=location(root)
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        row=db.execute("SELECT result FROM checkpoint_units WHERE lot=? AND step=? AND unit=? AND state='completed'",
                       (lot,STEP,file_id)).fetchone()
        if row is None or file_id==PUBLICATION.unit:
            raise KeyError('Extract assignment not completed')
        receipt_data=json.loads(row[0])
        receipt=receipt_data['result']
    from core.pipeline.task_store import artifacts_valid
    if not artifacts_valid(receipt_data['artifacts']):
        raise ValueError('Extract result missing or changed; run Verify')
    receipt['lot']=lot
    receipt['document']=Path(root)/'documents'/receipt['doc_json']
    receipt['pdf']=source_store(root).resolve(receipt['source_sha256'])
    if receipt['pdf'] is None:
        raise ValueError('Extract source missing; run Verify')
    return receipt
