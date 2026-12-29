"""Read-only, coalesced geometry sidecar refresh. Never writes Workspace or runs OCR."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import threading
import time
from uuid import uuid4
import zlib

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.geometry_publication import filter_publication
from core.workspace import expected_punch_gaps as gaps
from core.tools.expected_punch_visual_receipts import VisualReceipts

LOG = logging.getLogger(__name__)
CONFIG = '.geometry-gaps-refresh.json'
STATE = '.geometry-gaps-refresh-state.json'
LOCK = '.geometry-gaps-refresh.lock'
SCHEMA = 'nursind.geometry_refresh.v1'
DEBOUNCE = 8.0
POLL = 2.0
HEX = re.compile(r'^[0-9a-f]{64}$')
# Operations whose current implementation records each affected lot. Unknown
# journal operations, missing revisions or inventory inconsistencies fail back
# to the existing full read-only refresh, never to an unsafe partial result.
LOT_ACTIONS = frozenset({
    'activate','classify_page','d11_clock_reconciliation','delete_manual_source','edit_manual_source',
    'event_revision','import','import_ai','manual_evidence','projection_compatibility',
    'proof_bound_ocr_gap_confirmation','proof_bound_rotated_scan_visual_create','proof_bound_visual_create',
    'proof_bound_visual_delete','proof_bound_visual_gap_confirmation','proof_bound_visual_update',
    'protected_derived_geometry_rebind','protected_derived_page_reprocess','protected_scoped_parser_patch',
    'reattach_verified_sources','refresh','revoke','scoped_parser_patch','set_period','sync_parsed',
    'stage_ai','review','profile','row_date','scan_missing_rows','protected_page_reprocess_rollback',
})


class RefreshError(RuntimeError):
    """Stable user-safe failure code; no sensitive file content or paths."""


def _read_db(path):
    db = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=1)
    db.execute('PRAGMA query_only=ON')
    return db


def _revision(workspace):
    with closing(_read_db(workspace)) as db:
        return gaps.snapshot_revision(db)


def _config(workspace):
    path = workspace.parent / CONFIG
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
        if set(value) != {'schema','enabled','initial_cache_sha','visual_ledger','visual_sha'} or value['schema'] != SCHEMA:
            raise ValueError()
        if value['enabled'] is not True:
            return None
        if not HEX.fullmatch(value['initial_cache_sha']):
            raise ValueError()
        ledger, sha = value['visual_ledger'], value['visual_sha']
        if bool(ledger) != bool(sha) or (sha and not HEX.fullmatch(sha)):
            raise ValueError()
        if ledger:
            relative = Path(ledger)
            if relative.is_absolute() or '..' in relative.parts:
                raise ValueError()
            ledger = (workspace.parent / relative).resolve(strict=True)
            if not ledger.is_relative_to(workspace.parent) or not ledger.is_file():
                raise ValueError()
        return dict(initial_cache_sha=value['initial_cache_sha'],visual_ledger=ledger or None,visual_sha=sha or None)
    except (OSError,ValueError,TypeError,KeyError):
        raise RefreshError('invalid_refresh_configuration') from None


def _atomic_json(path, value):
    temp = path.with_name(path.name+'.'+uuid4().hex+'.tmp')
    try:
        with temp.open('x',encoding='utf-8') as stream:
            json.dump(value,stream,separators=(',',':'),sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp,path)
    finally:
        if temp.exists():
            temp.unlink()


@contextmanager
def _exclusive(path):
    """OS releases this persistent lock automatically on child exit/crash."""
    with path.open('a+b') as stream:
        if stream.tell()==0:
            stream.write(b'\0');stream.flush()
        stream.seek(0)
        try:
            if os.name=='nt':
                import msvcrt
                msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        except OSError:
            yield False
            return
        try:
            yield True
        finally:
            stream.seek(0)
            if os.name=='nt':
                msvcrt.locking(stream.fileno(),msvcrt.LK_UNLCK,1)
            else:
                fcntl.flock(stream.fileno(),fcntl.LOCK_UN)


def _metadata(path):
    with closing(_read_db(path)) as db:
        return dict(db.execute('SELECT key,value FROM metadata'))


def _validate_cache(path, visual_sha, *, expected_revision=None):
    with closing(_read_db(path)) as db:
        meta = dict(db.execute('SELECT key,value FROM metadata'))
        if (meta.get('schema')!=gaps.SCHEMA or meta.get('producer')!=gaps.producer()
                or meta.get('visual_sha')!=(visual_sha or '')):
            raise RefreshError('cache_producer_or_visual_changed')
        revision=int(meta['revision']);scanned=int(meta['scanned']);count=int(meta['gaps'])
        if expected_revision is not None and revision!=expected_revision:
            raise RefreshError('cache_revision_changed')
        if (db.execute('PRAGMA quick_check').fetchone()[0]!='ok'
                or db.execute('SELECT count(*) FROM census').fetchone()[0]!=scanned
                or db.execute('SELECT coalesce(sum(count),0) FROM candidate_pages').fetchone()[0]!=count
                or meta.get('identity')!=gaps.cache_identity(db,revision,visual_sha)):
            raise RefreshError('cache_integrity_failed')
        return meta


def _trusted_previous(path, state_path, config):
    digest=file_digest(path)
    if state_path.exists():
        try:
            state=json.loads(state_path.read_text(encoding='utf-8'))
            if state.get('schema')!=SCHEMA or state.get('visual_sha')!=(config['visual_sha'] or ''):
                raise ValueError()
            allowed={state['installed_sha']}
            pending=state.get('pending')
            if pending:
                if pending.get('from')!=state['installed_sha']:
                    raise ValueError()
                allowed.add(pending['to'])
            if digest not in allowed:
                raise ValueError()
        except (OSError,ValueError,TypeError,KeyError):
            raise RefreshError('cache_sha_untrusted') from None
    elif digest!=config['initial_cache_sha']:
        raise RefreshError('initial_cache_sha_untrusted')
    return digest


def _lot_scope(src,old,old_revision,revision):
    rows=src.execute('SELECT revision,action,lot FROM changes WHERE revision>? AND revision<=? ORDER BY revision',(old_revision,revision)).fetchall()
    if [r[0]for r in rows]!=list(range(old_revision+1,revision+1)) or any(action not in LOT_ACTIONS or not lot for _,action,lot in rows):
        return None
    affected={lot for _,_,lot in rows}
    old_counts=dict(old.execute('SELECT lot,count(*) FROM census GROUP BY lot'))
    current_counts=dict(src.execute('SELECT lot,count(*) FROM detail_projection GROUP BY lot'))
    # Any unexplained lot or changed inventory outside the journal scope
    # invalidates partial reuse, including deleted/new lots.
    if any(old_counts.get(lot,0)!=current_counts.get(lot,0) for lot in old_counts.keys()|current_counts.keys() if lot not in affected):
        return None
    if any(lot not in old_counts and lot not in current_counts for lot in affected):
        return None
    return affected


def _refresh_scoped(workspace,previous,output,revision,config):
    """Read payloads only in proven changed lots; otherwise call full refresh."""
    visual=VisualReceipts(config['visual_ledger'],config['visual_sha'],workspace.parent) if config['visual_ledger'] else None
    with closing(_read_db(workspace)) as src, closing(_read_db(previous)) as old:
        src.execute('BEGIN')
        metadata=dict(old.execute('SELECT key,value FROM metadata'))
        old_revision=int(metadata['revision'])
        if gaps.snapshot_revision(src)!=revision or old_revision>=revision:
            raise RefreshError('workspace_revision_changed')
        affected=_lot_scope(src,old,old_revision,revision)
        if affected is None:
            # Close read transactions before the canonical full fallback.
            pass
        else:
            markers=','.join('?'*len(affected));args=tuple(sorted(affected))
            with closing(sqlite3.connect(output.resolve().as_uri() + '?mode=rwc', uri=True)) as dst:
                dst.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE candidate_pages(lot TEXT,ref TEXT,page_sha TEXT NOT NULL,gaps TEXT NOT NULL,count INTEGER NOT NULL,PRIMARY KEY(lot,ref)); CREATE TABLE census(lot TEXT,ref TEXT,detail_sha TEXT,status TEXT,source_witness TEXT,PRIMARY KEY(lot,ref));')
                dst.execute('ATTACH DATABASE ? AS oldcache',(previous.resolve().as_uri()+'?mode=ro',))
                for table in ('census','candidate_pages'):
                    dst.execute(f'INSERT INTO {table} SELECT * FROM oldcache.{table} WHERE lot NOT IN ({markers})',args)
                reused=dst.execute('SELECT count(*) FROM census').fetchone()[0]
                read=changed=new=0
                for lot,ref,raw in src.execute(f'SELECT lot,ref,payload FROM detail_projection WHERE lot IN ({markers}) ORDER BY lot,ref',args):
                    read+=1;sha=hashlib.sha256(raw).hexdigest()
                    prior=old.execute('SELECT detail_sha,status,source_witness FROM census WHERE lot=? AND ref=?',(lot,ref)).fetchone()
                    witness=None;unchanged=bool(prior and prior[0]==sha)
                    if unchanged and prior[2]:
                        _,_,witness=gaps.source_witness(src,lot,ref);unchanged=witness==prior[2]
                    if unchanged:
                        dst.execute('INSERT INTO census VALUES(?,?,?,?,?)',(lot,ref,*prior))
                        previous_row=old.execute('SELECT page_sha,gaps,count FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
                        if previous_row:dst.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',(lot,ref,*previous_row))
                        reused+=1;continue
                    changed+=1;new+=int(prior is None)
                    try:
                        page=json.loads(zlib.decompress(raw))['page']
                        if page.get('page_ref')!=ref:raise ValueError('page_ref changed')
                        fresh,witness=gaps.assess_bound(page,visual,src,lot,ref)
                        items=gaps.materialize(page,fresh);status=fresh['status']
                        if items:dst.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',(lot,ref,fingerprint(page),json.dumps(items,ensure_ascii=False),len(items)))
                    except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError,zlib.error):
                        status='HOLD_MALFORMED_PAGE'
                    dst.execute('INSERT INTO census VALUES(?,?,?,?,?)',(lot,ref,sha,status,witness))
                scanned=dst.execute('SELECT count(*) FROM census').fetchone()[0]
                if scanned!=src.execute('SELECT count(*) FROM detail_projection').fetchone()[0]:
                    raise RefreshError('cache_census_incomplete')
                count=dst.execute('SELECT coalesce(sum(count),0) FROM candidate_pages').fetchone()[0]
                dst.executemany('INSERT INTO metadata VALUES(?,?)',[('schema',gaps.SCHEMA),('revision',str(revision)),('scanned',str(scanned)),('gaps',str(count)),('producer',gaps.producer()),('visual_sha',config['visual_sha'] or ''),('identity',gaps.cache_identity(dst,revision,config['visual_sha']))])
                if _revision(workspace)!=revision:raise RefreshError('workspace_revision_changed')
                dst.commit()
            return dict(revision=revision,scanned=scanned,gaps=count,reused=reused,changed=changed,new=new,removed=int(metadata['scanned'])-(scanned-new),payloads_read=read,affected_lots=len(affected),mode='scoped_lots')
    result=gaps.refresh(workspace,previous,output,revision,visual_ledger=config['visual_ledger'],visual_sha=config['visual_sha'])
    return dict(result,mode='full_fallback',payloads_read=result['scanned'])


# Retention is restricted to this worker's receipt, never arbitrary backups.
HISTORY_RECEIPT = '.worker-archives-v1.json'
HISTORY_KEEP = 2
ARCHIVE_NAME = re.compile(r'^rev([0-9]+)-([0-9a-f]{64})[.]sqlite$')


def _history_folder(path):
    folder=path.parent/'.geometry-gaps-history';folder.mkdir(exist_ok=True)
    if folder.resolve()!=folder or not folder.is_dir():raise RefreshError('archive_directory_untrusted')
    return folder


def _history_receipt(folder,initial_sha):
    path=folder/HISTORY_RECEIPT
    if not path.exists():return {'schema':SCHEMA,'pins':[initial_sha],'archives':{}}
    if path.is_symlink():raise RefreshError('archive_receipt_untrusted')
    data=json.loads(path.read_text(encoding='utf-8'))
    if set(data)!={'schema','pins','archives'} or data['schema']!=SCHEMA:raise RefreshError('archive_receipt_untrusted')
    if not isinstance(data['pins'],list) or not all(isinstance(z,str) and HEX.fullmatch(z) for z in data['pins']):raise RefreshError('archive_receipt_untrusted')
    if not isinstance(data['archives'],dict) or not all(ARCHIVE_NAME.fullmatch(k) and v==ARCHIVE_NAME.fullmatch(k)[2] for k,v in data['archives'].items()):raise RefreshError('archive_receipt_untrusted')
    if initial_sha not in data['pins']:data['pins'].append(initial_sha)
    return data


def _prune_archives(path,config):
    # Only after successful installation, under the same worker mutex.
    folder=_history_folder(path);data=_history_receipt(folder,config['initial_cache_sha']);removed=0
    records=sorted(data['archives'],key=lambda n:int(ARCHIVE_NAME.fullmatch(n)[1]),reverse=True)
    retain=set(n for n in records if data['archives'][n] in data['pins'])
    retain.update([n for n in records if n not in retain][:HISTORY_KEEP])
    for name in records:
        if name in retain:continue
        candidate=folder/name;digest=data['archives'][name]
        if not candidate.exists():
            del data['archives'][name];continue
        try:
            if candidate.is_symlink() or candidate.resolve()!=candidate or not candidate.is_file():continue
            meta=_metadata(candidate)
            if (meta.get('schema')!=gaps.SCHEMA or meta.get('revision')!=ARCHIVE_NAME.fullmatch(name)[1]
                    or meta.get('visual_sha')!=(config['visual_sha'] or '') or file_digest(candidate)!=digest):continue
            candidate.unlink();removed+=1;del data['archives'][name]
        except (OSError,sqlite3.Error):LOG.warning('Geometry archive unavailable; preserving it')
    _atomic_json(folder/HISTORY_RECEIPT,data)
    return removed


def _archive(path,digest,metadata,config):
    folder=_history_folder(path);data=_history_receipt(folder,config['initial_cache_sha'])
    dest=folder/f"rev{metadata['revision']}-{digest}.sqlite"
    if dest.exists():
        if dest.is_symlink() or dest.resolve()!=dest or file_digest(dest)!=digest:raise RefreshError('archive_sha_conflict')
        data['archives'][dest.name]=digest;_atomic_json(folder/HISTORY_RECEIPT,data)
        return
    # Hard link the immutable previous generation when supported; independent
    # replacement leaves the old inode intact, with no second file copy.
    try:
        os.link(path,dest)
    except OSError:
        import shutil
        temp=folder/(uuid4().hex+'.tmp')
        try:
            shutil.copyfile(path,temp)
            if file_digest(temp)!=digest:raise RefreshError('archive_sha_changed')
            with temp.open('r+b') as stream:os.fsync(stream.fileno())
            os.replace(temp,dest)
        finally:
            if temp.exists():temp.unlink()
    if file_digest(dest)!=digest:raise RefreshError('archive_sha_changed')
    data['archives'][dest.name]=digest;_atomic_json(folder/HISTORY_RECEIPT,data)


def refresh_once(workspace,revision,*,scope=None):
    with progress_operation(f'Geometry | publish revision={revision}',interval=10) as progress:
        progress.set_activity("checking cache seals and writer lock")
        result=_publish(workspace,revision,scope,progress)
        progress.finish(status=result['status'] if result['status']=='busy' else 'success',
                        details=f"{result['status']} gaps={result.get('gaps','-')} "
                        f"filtered={result.get('filtered',0)} output={gaps.cache_path(workspace)}")
        return result


def _publish(workspace,revision,scope,progress):
    workspace=Path(workspace).resolve();path=gaps.cache_path(workspace);state_path=workspace.parent/STATE;config=_config(workspace)
    if config is None:raise RefreshError('refresh_disabled')
    if not path.is_file():raise RefreshError('geometry_cache_missing')
    with _exclusive(workspace.parent/LOCK) as acquired:
        if not acquired:return {'status':'busy'}
        if _revision(workspace)!=revision:raise RefreshError('workspace_revision_changed')
        if config['visual_ledger'] and file_digest(config['visual_ledger'])!=config['visual_sha']:raise RefreshError('visual_ledger_sha_changed')
        old_sha=_trusted_previous(path,state_path,config);meta=_validate_cache(path,config['visual_sha'])
        if int(meta['revision'])==revision and scope is None:return {'status':'current','revision':revision}
        if scope is not None and int(meta['revision'])!=revision:raise RefreshError('scope_revision_changed')
        if int(meta['revision'])>revision:raise RefreshError('cache_revision_ahead')
        output=path.with_name(f'.geometry-gaps-refresh-{uuid4().hex}.sqlite')
        try:
            progress.set_activity("preparing diagnostic overlay")
            if scope is None:
                result=_refresh_scoped(workspace,path,output,revision,config)
            else:
                # Stage only the replaceable diagnostic overlay, never the Workspace.
                with closing(_read_db(path)) as old, closing(sqlite3.connect(output)) as dst:
                    old.backup(dst)
                result=dict(mode='reclassify',revision=revision,gaps=int(meta['gaps']))
            if _revision(workspace)!=revision:raise RefreshError('workspace_revision_changed')
            removed=filter_publication(workspace,path,output,revision,config['visual_sha'],scope=scope)
            if scope is not None and not removed:
                return dict(result,status='current',filtered=0)
            result.update(filtered=removed,gaps=result['gaps']-removed)
            progress.set_activity("verifying candidate counts and archiving previous overlay")
            newmeta=_validate_cache(output,config['visual_sha'],expected_revision=revision);new_sha=file_digest(output)
            if config['visual_ledger'] and file_digest(config['visual_ledger'])!=config['visual_sha']:raise RefreshError('visual_ledger_sha_changed')
            if file_digest(path)!=old_sha:raise RefreshError('installed_cache_changed')
            _archive(path,old_sha,meta,config)
            # Crash recovery accepts exactly either sealed side of this atomic
            # transition. A foreign replacement can never silently become base.
            state=dict(schema=SCHEMA,visual_sha=config['visual_sha'] or '',installed_sha=old_sha,pending={'from':old_sha,'to':new_sha,'revision':revision,'identity':newmeta['identity']})
            _atomic_json(state_path,state)
            progress.set_activity("installing verified overlay")
            for i in range(20):
                if _revision(workspace)!=revision:raise RefreshError('workspace_revision_changed')
                if file_digest(path)!=old_sha:raise RefreshError('installed_cache_changed')
                if _revision(workspace)!=revision:raise RefreshError('workspace_revision_changed')
                try:
                    os.replace(output,path);break
                except PermissionError:
                    if i==19:raise RefreshError('cache_busy') from None
                    time.sleep(.25)
            _atomic_json(state_path,dict(schema=SCHEMA,visual_sha=config['visual_sha'] or '',installed_sha=new_sha,revision=revision,identity=newmeta['identity']))
            try:pruned=_prune_archives(path,config) if scope is None else 0
            except (OSError,ValueError,TypeError,RefreshError,sqlite3.Error):
                LOG.warning('Geometry archive retention failed; preserving existing backups');pruned=0
            return dict(result,status='installed',sha256=new_sha,workspace_revision_after=_revision(workspace),archives_pruned=pruned)
        finally:
            if output.exists():output.unlink()


class GeometryRefreshController:
    """Small API-side poller; expensive work executes in a single child."""
    def __init__(self,workspace,*,debounce=DEBOUNCE,poll=POLL):
        self.workspace=Path(workspace).resolve();self.debounce=debounce;self.poll=poll
        self._stop=threading.Event();self._wake=threading.Event();self._lock=threading.Lock()
        self._thread=None;self._child=None;self._target=None;self._requested=None;self._error=None;self._failed=None

    def start(self):
        with self._lock:
            if self._thread is not None:return
            self._thread=threading.Thread(target=self._loop,name='geometry-refresh',daemon=True);self._thread.start()

    def close(self):
        self._stop.set();self._wake.set()
        with self._lock:child=self._child
        if child and child.poll() is None:child.terminate()
        if self._thread:self._thread.join(timeout=3)

    def status(self):
        try:revision=_revision(self.workspace)
        except (OSError,sqlite3.Error,TypeError):revision=None
        try:config=_config(self.workspace);enabled=config is not None;config_error=None
        except RefreshError as exc:enabled=False;config_error=str(exc)
        path=gaps.cache_path(self.workspace);meta={};geometry='missing'
        if path.is_file():
            try:
                meta=_metadata(path)
                geometry='current' if (meta.get('schema')==gaps.SCHEMA and meta.get('producer')==gaps.producer() and meta.get('revision')==str(revision)) else 'stale'
            except (OSError,sqlite3.Error):geometry='stale'
        with self._lock:
            target=self._target;requested=self._requested;error=self._error
        state=('current' if geometry=='current' else 'error' if config_error else 'disabled' if not enabled else 'refreshing' if target is not None else 'queued' if requested is not None else 'error' if error else geometry)
        return dict(state=state,geometry_status=geometry,workspace_revision=revision,cache_revision=int(meta['revision']) if str(meta.get('revision','')).isdigit() else None,gaps=int(meta['gaps']) if str(meta.get('gaps','')).isdigit() else None,scanned=int(meta['scanned']) if str(meta.get('scanned','')).isdigit() else None,last_error=config_error or error,enabled=enabled)

    def request(self,expected_revision):
        status=self.status()
        if type(expected_revision) is not int or expected_revision!=status['workspace_revision']:
            raise RefreshError('workspace_revision_changed')
        if not status['enabled'] or status['geometry_status']=='missing':raise RefreshError('refresh_not_configured')
        if status['geometry_status']=='current':return status
        with self._lock:
            self._requested=expected_revision;self._failed=None;self._error=None
        self._wake.set();return self.status()

    def _spawn(self,revision):
        env=dict(os.environ);src=str(Path(__file__).resolve().parents[2]);env['PYTHONPATH']=src+os.pathsep+env.get('PYTHONPATH','')
        flags=(getattr(subprocess,'BELOW_NORMAL_PRIORITY_CLASS',0)|getattr(subprocess,'CREATE_NO_WINDOW',0)) if os.name=='nt' else 0
        return subprocess.Popen([sys.executable,'-m','core.workspace.geometry_cache_refresh','--workspace',str(self.workspace),'--revision',str(revision),'--json'],env=env,stdout=subprocess.PIPE,text=True,creationflags=flags)

    def _loop(self):
        observed=None;changed_at=time.monotonic()
        while not self._stop.is_set():
            status=self.status();revision=status['workspace_revision'];now=time.monotonic()
            if revision!=observed:
                observed=revision;changed_at=now
                with self._lock:
                    self._failed=None;self._error=None
                    if self._requested is not None:self._requested=revision
            with self._lock:child=self._child;failed=self._failed
            if child is None and status['enabled'] and revision is not None and status['geometry_status']=='stale' and failed!=revision and now-changed_at>=self.debounce:
                try:
                    child=self._spawn(revision)
                    with self._lock:self._child=child;self._target=revision;self._requested=None
                except OSError:
                    with self._lock:self._failed=revision;self._error='worker_launch_failed'
            if child is not None and child.poll() is not None:
                try:result=json.loads(child.communicate()[0].strip().splitlines()[-1])
                except (ValueError,IndexError,TypeError):result={'status':'error','error':'worker_failed'}
                with self._lock:
                    target=self._target;self._child=None;self._target=None
                    if result.get('status')=='error' and target==revision:
                        self._failed=revision;self._error=result.get('error','worker_failed')
                    elif result.get('status')=='busy':changed_at=now
                    else:self._error=None
            self._wake.wait(self.poll);self._wake.clear()


def main():
    from core.drive.logging_utils import setup_logging
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--workspace',type=Path,required=True);p.add_argument('--revision',type=int,required=True)
    p.add_argument('--json',action='store_true')
    p.add_argument('--verbose',action='store_true')
    args=p.parse_args()
    setup_logging(args.verbose)
    if os.name!='nt':
        try:os.nice(10)
        except OSError:pass
    try:result=refresh_once(args.workspace,args.revision)
    except RefreshError as exc:result={'status':'error','error':str(exc)}
    except Exception:
        LOG.exception('geometry refresh worker failed');result={'status':'error','error':'worker_failed'}
    print(json.dumps(result) if args.json else
          f"Geometry {result['status']} | revision={args.revision} gaps={result.get('gaps','-')} "
          f"filtered={result.get('filtered',0)} | {gaps.cache_path(args.workspace)}",flush=True)
    if result['status']=='error':
        LOG.error('Geometry refresh failed: %s',result['error'])
        raise SystemExit(1)


if __name__=='__main__':main()
