"""Indexed, bounded-process resume of an existing visual coverage journal.

Only the original producer evaluates pages or defines the journal identity. No OCR
or canonical writes. The supervisor must be the exclusive journal writer.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import uuid
import zlib

from core.punch_coverage import visual_coverage_cli as original

MODULE = 'core.punch_coverage.visual_coverage_resume'
TRANSIENT_MEMORY = 75
FRESH_MEMORY_FAILURE = 76


def _seal(revision, block):
    p = Path(original.__file__)
    files = [p, *(p.with_name(name) for name in ('visual_coverage.py', 'visual.py', 'missing_token_geometry.py', 'inventory.py', 'missing_token_shadow.py'))]
    return dict(policy=original.POLICY, revision=revision, block=block, producer=original.code_digest(files))


def _paths(runs, out):
    runs = runs.resolve()
    if out.is_symlink():
        raise ValueError('require_diagnostics_sqlite')
    out = out.resolve()
    if not out.is_relative_to((runs / 'diagnostics').resolve()) or out.suffix != '.sqlite' or not out.is_file():
        raise ValueError('require_existing_diagnostics_sqlite')
    return runs, out


def _scope(src, block):
    where = 'lot LIKE ?' if block else '1=1'
    args = (block+'/%',) if block else ()
    # Composite PK is a covering index: never load a completed row's payload.
    return list(src.execute('select lot,ref from detail_projection where '+where+' order by lot,ref', args))


def _require_revision(src, revision):
    if original._revision(src) != revision:
        raise ValueError('workspace_revision_changed')


def _journal_scope(src, dst, revision, block):
    src.execute('BEGIN')
    try:
        _require_revision(src, revision)
        keys = _scope(src, block)
    finally:
        src.rollback()
    rec = dst.execute("select value from meta where key='seal'").fetchone()
    if not rec or json.loads(rec[0]) != _seal(revision, block):
        raise ValueError('journal_identity_mismatch')
    if not keys:
        raise ValueError('empty_scope')
    finished = set(dst.execute('select lot,ref from pages'))
    if not finished.issubset(keys):
        raise ValueError('journal_scope_mismatch')
    return keys, finished


def _result(lot, ref, raw, store, verified):
    try:
        page = json.loads(zlib.decompress(raw))['page']
        result = original._process(lot, ref, page, store, verified)
    except (ValueError, TypeError, KeyError, IndexError, OSError, RuntimeError, original.cv2.error) as exc:
        # A fresh worker must never convert native allocator exhaustion to HOLD.
        if type(exc).__name__ == 'FzErrorSystem' and ('malloc' in str(exc).lower() or 'memory' in str(exc).lower()):
            raise
        result = dict(status='HOLD', error=str(exc) if isinstance(exc, ValueError) and len(str(exc))<120 else type(exc).__name__, coverage_complete_claimed=False)
    return result, zlib.compress(json.dumps(result, ensure_ascii=False, allow_nan=False).encode(), 3)


def run_batch(runs, out, revision, block=None, limit=500):
    runs, out = _paths(runs, out)
    if not 1 <= limit <= 1000:
        raise ValueError('limit_outside_1_1000')
    store = original.PDFSources(runs/'sources')
    verified = {}
    original.cv2.setNumThreads(1)
    started=time.monotonic(); processed=0
    with closing(original._readonly(runs/'.workspace.sqlite')) as src, closing(sqlite3.connect(out, timeout=20)) as dst:
        keys, finished = _journal_scope(src, dst, revision, block)
        total = len(keys)
        pending = [key for key in keys if key not in finished][:limit]
        counts = Counter(dict(dst.execute('select status,count(*) from pages group by status')))
        for lot, ref in pending:
            t=time.monotonic()
            src.execute('BEGIN')
            try:
                _require_revision(src, revision)
                row=src.execute('select payload from detail_projection where lot=? and ref=?', (lot, ref)).fetchone()
                if row is None:
                    raise ValueError('missing_pending_detail')
                raw=row[0]
            finally:
                src.rollback()
            detail_sha=sha256(raw).hexdigest()
            try:
                result, packed = _result(lot, ref, raw, store, verified)
            except BaseException as exc:
                if type(exc).__name__ == 'FzErrorSystem' and ('malloc' in str(exc).lower() or 'memory' in str(exc).lower()):
                    print(json.dumps(dict(status='ALLOCATOR_FAILURE',lot=lot,ref=ref,committed_in_worker=processed,error=type(exc).__name__,message=str(exc))),flush=True)
                    return TRANSIENT_MEMORY if processed else FRESH_MEMORY_FAILURE
                raise
            _require_revision(src, revision)
            with dst:
                dst.execute('insert into pages values(?,?,?,?,?,?)',(lot,ref,result['status'],detail_sha,packed,round((time.monotonic()-t)*1000)))
            finished.add((lot,ref));counts[result['status']]+=1;processed+=1
            if processed%50==0:
                print(f'visual {len(finished)}/{total} {dict(counts)}; {processed/(time.monotonic()-started):.2f} pages/s',flush=True)
        _require_revision(src, revision)
        summary=dict(status='COMPLETE' if len(finished)==total else 'INCOMPLETE',expected=total,processed=len(finished),counts=dict(counts),seconds=round(time.monotonic()-started,2),new_ocr_calls=0,canonical_changes=0,coverage_complete_claimed=False)
        with dst:dst.execute('insert or replace into meta values(?,?)',('summary',json.dumps(summary)))
        print(json.dumps(summary),flush=True)
        return summary


def supervise(runs,out,revision,block,limit):
    runs,out=_paths(runs,out)
    lock=out.with_suffix(out.suffix+'.resume.lock')
    token=uuid.uuid4().hex
    fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY)
    with os.fdopen(fd,'w') as f:json.dump(dict(pid=os.getpid(),token=token),f)
    try:
        # Verify immediately, including when a stale summary says COMPLETE.
        with closing(original._readonly(runs/'.workspace.sqlite')) as src, closing(sqlite3.connect(out,timeout=20)) as dst:
            keys,finished=_journal_scope(src,dst,revision,block)
        command=[sys.executable,'-m',MODULE,'--runs',str(runs),'--out',str(out),'--revision',str(revision),'--batch-size',str(limit),'--worker-token',token]
        if block:command+=['--block',block]
        while True:
            result=subprocess.run(command,check=False)
            if result.returncode==TRANSIENT_MEMORY:
                # A child with committed pages may have accumulated native state.
                # Retry the still-pending key once in an entirely fresh process.
                print('visual worker allocator failure after progress; retrying uncommitted key in fresh process',flush=True)
                continue
            if result.returncode:
                raise SystemExit(result.returncode)
            with closing(original._readonly(runs/'.workspace.sqlite')) as src, closing(sqlite3.connect(out,timeout=20)) as dst:
                keys,new_finished=_journal_scope(src,dst,revision,block)
                if len(new_finished)==len(keys):return
                if not finished.issubset(new_finished) or len(new_finished)<=len(finished):raise ValueError('no_resume_progress')
                finished=new_finished
    finally:
        lock.unlink()


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runs',type=Path,default=Path('runs'));p.add_argument('--out',type=Path,required=True);p.add_argument('--revision',type=int,required=True);p.add_argument('--block',choices=['Blocco 1','Blocco 2-input']);p.add_argument('--batch-size',type=int,default=500);p.add_argument('--worker-token',help=argparse.SUPPRESS);a=p.parse_args(argv)
    if not 1<=a.batch_size<=1000:p.error('batch-size must be 1..1000')
    if a.worker_token:
        _,out=_paths(a.runs,a.out); lock=out.with_suffix(out.suffix+'.resume.lock');info=json.loads(lock.read_text())
        if info['token']!=a.worker_token:raise ValueError('invalid_worker_token')
        code=run_batch(a.runs,a.out,a.revision,a.block,a.batch_size)
        if isinstance(code,int):raise SystemExit(code)
    else:supervise(a.runs,a.out,a.revision,a.block,a.batch_size)


if __name__=='__main__':main()
