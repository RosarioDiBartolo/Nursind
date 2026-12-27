"""Read-only pinned SQLite snapshot and independent frozen diagnostic runtime."""
from contextlib import closing, ExitStack
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import sys

from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation

LOG = logging.getLogger(__name__)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ro(path):
    db = sqlite3.connect(path.resolve(strict=True).as_uri()+'?mode=ro', uri=True)
    db.execute('PRAGMA query_only=ON')
    return db


def revision(db):
    return int(db.execute("select value from metadata where key='revision'").fetchone()[0])


def snapshot_identity(db, *, geometry=False):
    """Stable sampled raw hashes and exact row counts; no decoding or OCR."""
    tables = ('census', 'candidate_pages') if geometry else ('pages', 'detail_projection', 'documents')
    schema = db.execute("select type,name,tbl_name,sql from sqlite_master order by type,name").fetchall()
    counts = {t: db.execute(f'select count(*) from {t}').fetchone()[0] for t in tables}
    sample = {}
    for table in tables:
        # Primary-key first and last three from each block. Raw BLOBs retained only in hash.
        key = 'id' if table == 'documents' else 'ref'
        for block in ('Blocco 1/', 'Blocco 2-input/'):
            for direction in ('ASC', 'DESC'):
                rows = db.execute(f'select * from {table} where lot>=? and lot<? order by lot {direction},{key} {direction} limit 3',
                                  (block, block[:-1]+'0')).fetchall()
                sample[f'{table}:{block}:{direction}'] = [
                    fingerprint([sha256(v).hexdigest() if isinstance(v, bytes) else v for v in row]) for row in rows]
    return dict(schema_sha=fingerprint(schema), metadata=dict(db.execute('select key,value from metadata')),
                counts=counts, sampled_raw_sha=sample)


def backup_db(source, target, expected, *, geometry, op):
    require(not target.exists(), 'snapshot destination exists')
    with closing(sqlite3.connect(target)) as dst:
        op.phase(f'Backup {"geometry" if geometry else "Workspace"}', total=source.execute('pragma page_count').fetchone()[0])
        last = 0

        def progress(status, remaining, total):
            nonlocal last
            completed = total-remaining
            op.advance(completed-last)
            last = completed
            if status in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                op.set_activity('SQLite busy/locked; waiting')
            else:
                op.set_activity('SQLite online backup')

        source.backup(dst, pages=4096, progress=progress, sleep=0.25)
        dst.commit()
        op.phase(f'Verify {"geometry" if geometry else "Workspace"} quick_check (read only)')
        require(dst.execute('pragma quick_check').fetchall()==[('ok',)], 'snapshot quick_check failed')
        require(snapshot_identity(dst, geometry=geometry)==expected, 'snapshot source/destination seal mismatch')


POLICY_PROBE = """
import json
from pathlib import Path
from core.workspace import coverage_obligations as cov, expected_punch_gaps as geo, global_parser_replay as replay
from core.pipeline_audit.journal import code_policy
from core.punch_coverage.benchmarks.acceptance_bridge_candidate import visual_producer
from core.pipeline.fingerprints import file_digest
print(json.dumps(dict(obligations=cov.policy_digest(),audit=code_policy(),geometry=geo.producer(),
 visual=visual_producer(),parser=replay.current_parser(),replay_code=file_digest(Path(replay.__file__)),
 composition=replay.POLICY, module=str(Path(cov.__file__).resolve()))))
"""


def probe(src):
    # -I rejects inherited Python paths, then force ONLY intended source tree first.
    code = 'import sys;sys.path.insert(0,'+repr(str(src.resolve()))+');'+POLICY_PROBE
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
    result = subprocess.run([sys.executable,'-I','-B','-c',code],check=True,capture_output=True,text=True,env=env)
    value = json.loads(result.stdout)
    require(Path(value.pop('module')).is_relative_to(src.resolve()), 'runtime imported wrong code')
    return value


def runtime_manifest(root):
    manifest = {}
    for directory, dirs, names in os.walk(root, followlinks=False):
        folder = Path(directory)
        dirs[:] = [d for d in dirs if d != '__pycache__']
        for d in dirs:
            require(not (folder/d).lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT, 'source directory reparse point')
        for name in names:
            if name.endswith(('.pyc','.pyo')):
                continue
            path = folder/name
            require(not path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT, 'source file reparse point')
            manifest[path.relative_to(root).as_posix()] = file_digest(path)
    return manifest


def junction(path, target):
    require(not os.path.lexists(path) and target.is_dir() and target.resolve()==target, 'invalid junction target')
    # No destructive commands; exact fixed paths, literal arguments, no path from external content.
    subprocess.run(['cmd.exe','/d','/c','mklink','/J',str(path),str(target)],check=True,capture_output=True)
    require(path.resolve(strict=True)==target, 'junction resolves to unexpected target')


def meta(path, key):
    with closing(ro(path)) as db:
        return json.loads(db.execute('select value from meta where key=?',(key,)).fetchone()[0])


def seals(runs, rev, seal_id):
    ob = meta(runs/'diagnostics/coverage-obligations-v1/full.sqlite','seal')
    audit = meta(runs/'diagnostics/pipeline-audit-v1-final-rev3505/audit.sqlite','identity')
    require(ob['revision']==audit['revision']==rev and fingerprint(ob)==seal_id, 'journal revision/seal mismatch')
    return ob, audit


def create_snapshot(project, rev, seal_id, expected_pages=72590, expected_receipts=9952):
    project = project.resolve(strict=True)
    runs = project/'runs'
    require(runs.resolve(strict=True)==runs, 'runs must be real directory')
    dest = runs/f'.audit-snapshot-rev{rev}'
    require(not os.path.lexists(dest) and dest.parent==runs, 'snapshot already exists or unsafe path')
    paths = [runs/'.workspace.sqlite', runs/'.geometry-gaps.sqlite']
    require(all(p.resolve(strict=True)==p for p in paths), 'unsafe input database')
    ob, audit = seals(runs,rev,seal_id)
    src = project/'src'
    size = sum(p.stat().st_size for p in paths)
    require(shutil.disk_usage(runs).free >= size + 20*1024**3, 'insufficient space (20GiB reserve)')
    with progress_operation(f'Audit snapshot rev{rev}') as op, ExitStack() as stack:
        op.phase('Pin SQLite read transactions and verify source seals')
        originals = [stack.enter_context(closing(ro(p))) for p in paths]
        for db in originals:
            db.execute('BEGIN')
            require(revision(db)==rev,'source revision mismatch')
        identities = [snapshot_identity(db,geometry=bool(i)) for i,db in enumerate(originals)]
        require(identities[0]['counts']['pages']==identities[0]['counts']['detail_projection']==
                identities[1]['counts']['census']==expected_pages, 'unexpected page counts')
        require(identities[1]['metadata']==ob['geometry'], 'geometry seal mismatch')
        live_policy = probe(src)
        require(live_policy['obligations']==ob['producer'] and live_policy['audit']==audit['consumer_policy']
                and live_policy['geometry']==ob['geometry']['producer'], 'runtime policy mismatch')
        require(all(s['producer']==live_policy['visual'] for s in ob['visual']) and all(
            s['parser']==live_policy['parser'] and s['composition']==live_policy['composition']
            and s['replay_code']==live_policy['replay_code'] for s in ob['replay']), 'upstream code mismatch')
        dest.mkdir(exist_ok=False)
        op.phase('Freeze source code and resources (no Git tree or caches)')
        source_manifest=runtime_manifest(src)
        frozen=dest/'frozen-code/src'
        shutil.copytree(src,frozen,ignore=shutil.ignore_patterns('__pycache__','*.pyc','*.pyo'))
        require(runtime_manifest(frozen)==source_manifest==runtime_manifest(src),'frozen code byte mismatch')
        require(probe(frozen)==live_policy,'frozen policy mismatch')
        for i,db in enumerate(originals):
            backup_db(db,dest/paths[i].name,identities[i],geometry=bool(i),op=op)
        op.phase('Verify live revision unchanged and bind exact diagnostic/source junctions')
        for i,p in enumerate(paths):
            with closing(ro(p)) as check:
                require(revision(check)==rev and snapshot_identity(check,geometry=bool(i))==identities[i],
                        'live revision or sampled identity changed during backup')
        for name in ('diagnostics','sources'):
            junction(dest/name,runs/name)
        from core.workspace.analysis_recovery_queue import receipt_files
        from core.workspace.analysis_recovery import source_paths
        a={str(p.resolve(strict=True)) for p in receipt_files(runs)}
        b={str(p.resolve(strict=True)) for p in receipt_files(dest)}
        c={str(p.resolve(strict=True)) for p in source_paths(runs)}
        d={str(p.resolve(strict=True)) for p in source_paths(dest)}
        require(a==b and len(a)==expected_receipts and c==d,'historical receipt path set changed')
        with closing(ro(runs/'diagnostics/coverage-obligations-v1/full.receipts.sqlite')) as idx:
            indexed={x[0] for x in idx.execute('select path from files')}
        require(indexed==a,'receipt index path set changed')
        require(seals(runs,rev,seal_id)==(ob,audit),'journal seal changed during backup')
        result=dict(schema='nursind.audit_snapshot.v1',status='READY_FOR_READ_ONLY_RESUME',
                    revision=rev,path=str(dest),source=str(runs),obligation_seal=seal_id,
                    code_policy=live_policy,code_manifest_sha=fingerprint(source_manifest),
                    code_files=len(source_manifest),databases=identities,receipt_files=len(a),
                    source_paths=len(c),receipt_path_sha=fingerprint(sorted(a)),junctions={n:str((dest/n).resolve()) for n in ('diagnostics','sources')},
                    copied_bytes=sum((dest/p.name).stat().st_size for p in paths),
                    publication='PROPOSAL_ONLY')
        result['id']=fingerprint(result)
        with (dest/'snapshot-seal.json').open('x',encoding='utf-8') as f:
            json.dump(result,f,ensure_ascii=False,indent=2)
        op.finish(details=f'{expected_pages} pages, {len(a)} receipts, exact code and SQLite identities, {dest}')
        return result
