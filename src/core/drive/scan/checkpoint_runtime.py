"""Scan folder checkpoints and full-census publication under the S1 lot lease."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import logging

from core.drive.scan import runtime
from core.drive.scan.config import exclude_terms_normalized
from core.drive.scan.inventory import (extract_plan, identity, initialize, location, publish,
                                       read_inventory, snapshot)
from core.drive.io_json import write_json
from core.documents.retained_sources import read_retained, include_retained
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit, register_plan, invalidate
from core.pipeline.completion import completed_with_progress
from core.pipeline.fingerprints import fingerprint
from core.workspace.store import Workspace

logger = logging.getLogger(__name__)
ROOT = WorkKey('scan','@inventory')


def _unit(key, source, settings):
    return WorkUnit(key, source, 'scan-v1', settings)


def _report(root_id, reports):
    included, filtered = runtime.merge_reports_to_maps(reports)
    found = [runtime._build_employee_found_entry(employee=r['employee'], employee_id=r['employee_id'], counts=r['counts']) for r in reports]
    empty = [r for r in found if not r['included_files']]
    report = dict(root_id=root_id, employee_total=len(reports), employee_succeeded=len(reports),
                  employee_failed=0, employees_found=found, included_total=len(included),
                  filtered_total=len(filtered), employees_without_included_files_count=len(empty),
                  employees_without_included_files=empty, scan_errors=[])
    return dict(root_id=root_id, employee_count=len(reports), generated_at=datetime.now(timezone.utc).isoformat(),
                complete=True, report=report, included={k:v.model_dump() for k,v in included.items()},
                filtered={k:v.model_dump() for k,v in filtered.items()})


def run_checkpoint_scan(config, verbose=False, *, mode=ExecutionMode.RESUME):
    from core.drive.auth_service import load_creds
    from core.drive.drive_client import get_drive_service
    root = config.paths.pipeline_root
    path, lot = location(root)
    settings = config.step('scan')
    terms = settings.get('exclude_terms', exclude_terms_normalized)
    retained = read_retained(root, config.drive_root_id)
    config_id = fingerprint([terms, retained]) if retained else fingerprint(terms)
    ws = Workspace(path)
    with ws.checkpoints(lot, recover_steps=('scan', 'scan_folder')) as cp:
        with cp.transaction() as db:
            initialize(db)
            active=db.execute('SELECT root_id,complete FROM scan_inventory WHERE lot=?',(lot,)).fetchone()
            state=db.execute("SELECT state FROM checkpoint_units WHERE lot=? AND step='scan' AND unit='@inventory'",(lot,)).fetchone()
            saved=db.execute('SELECT root_id,config_id FROM scan_plans WHERE lot=?',(lot,)).fetchone()
            if mode==ExecutionMode.RESUME and active and tuple(active)==(config.drive_root_id,1) and state and state[0]=='completed' and saved and tuple(saved)==(config.drive_root_id,config_id):
                return {'status':'ok','stats':{'reused':1}}
            previous = snapshot(db, lot, require_complete=False)
            plan = db.execute('SELECT root_id,config_id,folders,root_prefix FROM scan_plans WHERE lot=?',(lot,)).fetchone()
        if previous is None:
            legacy = read_inventory(root, strict=False, require_complete=False)
            if legacy and legacy['root_id'] == config.drive_root_id:
                with cp.transaction() as db:
                    publish(db,lot,legacy)
                    previous = legacy
        if mode == ExecutionMode.VERIFY and previous and previous['complete']:
            cp.verify('scan', validate_result=lambda db,key,result: bool(
                (current:=snapshot(db,lot,require_complete=False)) and current['complete'] and identity(current)==result['identity']))
        need_discovery = (mode == ExecutionMode.REFRESH or plan is None or
                          tuple(plan[:2]) != (config.drive_root_id,config_id))
        # Adopt a positively reported legacy census on Resume without network.
        if (need_discovery and mode != ExecutionMode.REFRESH and previous and previous['complete']
                and previous['root_id']==config.drive_root_id and previous['report'].get('employee_failed')==0 and plan is None and not retained):
            cp.register_plan([_unit(ROOT, config.drive_root_id,config_id)],replace_step='scan')
            claims=cp.claim('scan')
            with cp.transaction() as db:
                if claims:
                    cp.confirm(claims[0],{'identity':identity(previous)},db=db)
                extract_plan(db,lot,previous)
                db.execute('INSERT OR REPLACE INTO scan_plans VALUES (?,?,?,?,?)',(lot,config.drive_root_id,config_id,'[]',None))
            return {'status':'ok','stats':{'reused':1}}
        if not need_discovery and previous and previous['complete']:
            with cp.transaction() as db:
                state=db.execute("SELECT state FROM checkpoint_units WHERE lot=? AND step='scan' AND unit='@inventory'",(lot,)).fetchone()
            if state and state[0]=='completed':
                return {'status':'ok','stats':{'reused':1}}
            # Verify invalidated the inventory: rediscover rather than publishing an empty imported plan.
            need_discovery=True
        creds = None
        if need_discovery:
            # Block consumers before any Drive I/O; preserve the last active rows.
            with cp.transaction() as db:
                register_plan(db,lot,[_unit(ROOT,config.drive_root_id,config_id)],replace_step='scan')
                state=db.execute("SELECT state FROM checkpoint_units WHERE lot=? AND step='scan' AND unit='@inventory'",(lot,)).fetchone()[0]
                if state=='failed' and mode!=ExecutionMode.REFRESH:
                    return {'status':'warning','stats':{'failed':1}}
                if mode==ExecutionMode.REFRESH or state=='completed':
                    invalidate(db,lot,[ROOT])
                if previous is None:
                    publish(db,lot,dict(root_id=config.drive_root_id,employee_count=0,generated_at='',complete=False,report={},included={},filtered={}))
                else:
                    db.execute('UPDATE scan_inventory SET complete=0 WHERE lot=?',(lot,))
                db.execute('DELETE FROM scan_plans WHERE lot=?',(lot,))
            try:
                creds=load_creds()
                drive=get_drive_service(creds)
                prefix=runtime.get_root_name(drive,config.drive_root_id,logger)
                if prefix is None:
                    raise RuntimeError("Scan root metadata unavailable")
                folders=[f for f in runtime.list_children(drive,config.drive_root_id) if f.get('mimeType')==runtime.FOLDER_MIME]
            except Exception:
                claims=cp.claim('scan')
                if claims:
                    cp.fail(claims[0],'drive_discovery_failed')
                logger.warning('Scan discovery failed; previous inventory retained')
                return {'status':'warning','stats':{'failed':1}}
            with cp.transaction() as db:
                units=[_unit(WorkKey('scan_folder',f['id']),fingerprint(f),config_id) for f in folders]
                register_plan(db,lot,units,replace_step='scan_folder')
                invalidate(db,lot,[u.key for u in units])
                db.execute('INSERT INTO scan_plans VALUES (?,?,?,?,?)',(lot,config.drive_root_id,config_id,json.dumps(folders),prefix))
        else:
            folders,prefix=json.loads(plan[2]),plan[3]
        lookup={f['id']:f for f in folders}
        claims=cp.claim('scan_folder',limit=max(1,len(folders)))
        if claims:
            try:
                creds=creds or load_creds()
            except Exception:
                for claim in claims:
                    cp.fail(claim,'drive_credentials_unavailable')
                return {'status':'warning','stats':{'failed':len(claims)}}
            with ThreadPoolExecutor(max_workers=int(settings.get('workers',8))) as pool:
                futures={pool.submit(runtime.build_folder_report,creds,lookup[c.key.unit],terms,root_prefix=prefix):c for c in claims}
                for future in completed_with_progress(futures,stage='Scan folders'):
                    claim=futures[future]
                    try:
                        result=future.result()
                        cp.confirm(claim,result)
                    except Exception:
                        cp.fail(claim,'folder_scan_failed')
        with cp.transaction() as db:
            rows=db.execute("SELECT state,result FROM checkpoint_units WHERE lot=? AND step='scan_folder' AND state<>'retired' ORDER BY unit",(lot,)).fetchall()
        failed=sum(row[0]!='completed' for row in rows)
        if failed or len(rows)!=len(folders):
            logger.warning('Scan incomplete | folders=%s pending=%s; previous inventory retained',len(folders),failed)
            return {'status':'warning','stats':{'failed':failed,'folders':len(folders)}}
        data=include_retained(_report(config.drive_root_id,[json.loads(row[1])['result'] for row in rows]),retained)
        root_claim=cp.claim('scan')[0]
        with cp.transaction() as db:
            publish(db,lot,data)
            extract_plan(db,lot,data)
            cp.confirm(root_claim,{'identity':identity(data)},db=db)
        write_json(str(config.paths.scan_report),data['report'])
        stats = dict(folders=len(folders), included=len(data['included']), filtered=len(data['filtered']))
        if retained:
            stats['retained_local'] = data['report']['retained_local_total']
        return {'status':'ok','stats':stats}
