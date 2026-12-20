"""Workspace-native scan inventory and read-only legacy adapter."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from core.documents.pdf_sources import runs_root
from core.drive.index import MapIndex
from core.drive.io_json import load_json
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit, register_plan
from core.pipeline.fingerprints import fingerprint


def location(artifacts):
    root = Path(artifacts).resolve()
    runs = runs_root(root)
    return runs / '.workspace.sqlite', root.relative_to(runs).as_posix()


def initialize(db):
    db.execute('''CREATE TABLE IF NOT EXISTS scan_inventory (
        lot TEXT PRIMARY KEY, root_id TEXT NOT NULL, employee_count INTEGER NOT NULL,
        generated_at TEXT NOT NULL, complete INTEGER NOT NULL, report TEXT NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS scan_items (
        lot TEXT NOT NULL, file_id TEXT NOT NULL, classification TEXT NOT NULL,
        payload TEXT NOT NULL, PRIMARY KEY(lot,file_id,classification))''')
    db.execute('''CREATE TABLE IF NOT EXISTS scan_plans (
        lot TEXT PRIMARY KEY, root_id TEXT NOT NULL, config_id TEXT NOT NULL,
        folders TEXT NOT NULL, root_prefix TEXT)''')


def _exists(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE name='scan_inventory'").fetchone()


def snapshot(db, lot, *, require_complete=True):
    if not _exists(db):
        return None
    row = db.execute('SELECT root_id,employee_count,generated_at,complete,report FROM scan_inventory WHERE lot=?', (lot,)).fetchone()
    if row is None:
        return None
    root_id, count, generated, complete, raw = row
    if require_complete and not complete:
        raise ValueError('Scan inventory incomplete; resume before consuming')
    maps = {'included': {}, 'filtered': {}}
    for key, classification, payload in db.execute('SELECT file_id,classification,payload FROM scan_items WHERE lot=? ORDER BY file_id', (lot,)):
        maps[classification][key] = json.loads(payload)
    return dict(root_id=root_id, employee_count=count, generated_at=generated,
                complete=bool(complete), report=json.loads(raw), **maps)


def read_inventory(root, *, require_complete=True, strict=True, db=None, lot=None):
    """Return the active logical inventory; never fall back to stale JSON after migration."""
    root = Path(root)
    if db is not None:
        found = snapshot(db, lot, require_complete=require_complete)
    else:
        path, lot = location(root)
        found = None
        if path.is_file():
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.execute('BEGIN')
                found = snapshot(conn, lot, require_complete=require_complete)
    if found is not None:
        return found
    path = root / 'scan/included.index.json'
    if not path.is_file():
        if strict:
            raise FileNotFoundError('Scan inventory not available')
        return None
    inc = load_json(str(path))
    exc_path = root / 'scan/filtered.index.json'
    exc = load_json(str(exc_path)) if exc_path.is_file() else {'files':{}}
    report_path = root / 'scan/scan_directory.report.json'
    report = load_json(str(report_path)) if report_path.is_file() else {}
    complete = not bool(report.get('employee_failed'))
    if require_complete and not complete:
        raise ValueError('Legacy scan inventory incomplete')
    included = inc['files']
    filtered = exc['files']
    if not isinstance(included,dict) or not isinstance(filtered,dict):
        raise ValueError('Invalid legacy scan inventory')
    return dict(root_id=inc.get('root_id'), employee_count=inc.get('employee_count',len({v.get('employee') for v in included.values()})),
                generated_at=inc.get('generated_at',''), complete=complete, report=report,
                included=included, filtered=filtered)


def index_for(root, classification='included', *, require_complete=True):
    data = read_inventory(root, require_complete=require_complete)
    result=MapIndex.generate_index(data['root_id'],data['employee_count'],data[classification])
    result.generated_at=data['generated_at']
    return result


def publish(db, lot, data):
    """Replace active rows only after a complete census (or legacy import)."""
    initialize(db)
    db.execute('INSERT OR REPLACE INTO scan_inventory VALUES (?,?,?,?,?,?)',
               (lot,data['root_id'],data['employee_count'],data['generated_at'],int(data['complete']),json.dumps(data['report'])))
    db.execute('DELETE FROM scan_items WHERE lot=?', (lot,))
    db.executemany('INSERT INTO scan_items VALUES (?,?,?,?)',
                   ((lot, key, kind, json.dumps(value, sort_keys=True))
                    for kind in ('included','filtered') for key,value in data[kind].items()))


def extract_plan(db, lot, inventory):
    """Stable per-assignment input identity; successful scans alone retire absent units."""
    units = [WorkUnit(WorkKey('extract_documents', key), fingerprint(value), 'page_record_v1', 'source-v1')
             for key,value in inventory['included'].items() if value.get('type') != 'folder']
    # The publication unit also covers an empty lot and pruning removed assignments.
    publication = WorkUnit(WorkKey('extract_documents', '@inventory'),
                           fingerprint(sorted((u.key.unit,u.input_id) for u in units)),
                           'manifest-v1','source-v1')
    return register_plan(db, lot, [publication, *units], replace_step='extract_documents')


def identity(data):
    return fingerprint([data['root_id'],data['included'],data['filtered']])


def scan_index(root, classification='included', **kwargs):
    """Legacy reader shape without requiring the legacy index file."""
    data = read_inventory(root, **kwargs)
    if data is None:
        return None
    return dict(root_id=data['root_id'], employee_count=data['employee_count'],
                generated_at=data['generated_at'], total_files=len(data[classification]),
                files=data[classification])
