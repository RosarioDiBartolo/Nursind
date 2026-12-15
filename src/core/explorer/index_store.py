"""Atomic, version-bound SQLite derivative; canonical generations remain untouched."""
from collections import defaultdict
from contextlib import closing
from functools import lru_cache
import json
import logging
import os
from pathlib import Path
import sqlite3
from tempfile import NamedTemporaryFile

from core.explorer.index_projection import project_page, operational_projection
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.semantic.delivery_gaps import POLICY, failures, manual_pages, revision

logger = logging.getLogger(__name__)
SCHEMA = 1
INDEX_POLICY = fingerprint([SCHEMA, POLICY, code_digest([
    __file__, Path(__file__).with_name('index_projection.py'),
    Path(__file__).parents[1]/'semantic/page_calendar.py'])])


def index_path(root, stage):
    if stage not in ('parsed','effective'):
        raise ValueError('Invalid Explorer stage')
    return root/'explorer'/f'{stage}.sqlite'


def stamp(path):
    try:
        s = path.stat()
        return s.st_mtime_ns, s.st_ctime_ns, s.st_size, s.st_ino
    except FileNotFoundError:
        return None


def _connect(path):
    return sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)


def _identity(info):
    return dict(schema=SCHEMA, policy=INDEX_POLICY, generation=info['generation'], stage=info['stage'])


def _metadata(db):
    return json.loads(db.execute('SELECT value FROM metadata WHERE key=?', ('identity',)).fetchone()[0])


def current_index(root, info):
    path = index_path(root, info['stage'])
    if not path.is_file():
        return False
    try:
        with closing(_connect(path)) as db:
            return _metadata(db) == _identity(info)
    except (sqlite3.Error, ValueError, TypeError, IndexError):
        return False


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def ensure_index(root, info, documents=None, report=None, *, force=False):
    """Build only in pipeline/explicit maintenance, never from an HTTP request."""
    from core.semantic.publication import manifest, read_documents, generation, expected_files
    from core.semantic.generation_storage import receipt_files
    from core.drive.io_json import load_json
    from core.pipeline.fingerprints import file_digest

    path = index_path(root, info['stage'])
    stage = info['stage']
    with progress_operation(f'Explorer | indice persistente {stage}') as progress:
        if not force and current_index(root, info):
            progress.finish(details=f'riusato=1 | output={path}')
            return dict(stage=stage, path=str(path), reused=True)
        if manifest(root, stage)['generation'] != info['generation']:
            raise ValueError('Publication changed before index build')
        folder = generation(root, stage, info)
        if stage == 'effective' and report is None:
            checks = receipt_files(folder, info, expected_files(info))
            if file_digest(folder/'merge_report.json') != checks['merge_report.json']:
                raise ValueError('Invalid merge report checksum')
            report = load_json(str(folder/'merge_report.json'))
        by_page = defaultdict(list)
        for decision in (report or {}).get('ai_review', {}).get('decisions', []):
            by_page[decision['page_ref']].append(decision)
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=path.parent, suffix='.sqlite', delete=False) as handle:
            temp = Path(handle.name)
        try:
            employees, document_ids = set(), set()
            count = 0
            with closing(sqlite3.connect(temp)) as db:
                db.executescript('''
                    CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                    CREATE TABLE pages(ref TEXT PRIMARY KEY, doc TEXT NOT NULL, number INTEGER NOT NULL,
                                       payload TEXT NOT NULL, decisions TEXT NOT NULL, UNIQUE(doc,number));
                ''')
                iterable = documents if documents is not None else read_documents(root,stage,info)
                for doc in track_progress(iterable, total=len(info['document_hashes']),
                                          stage=f'Explorer | proiezione {stage}'):
                    key = doc['document_id']
                    document_ids.add(key)
                    for ordinal, page in enumerate(doc['pages'],1):
                        decisions = by_page.get(page['page_ref'], [])
                        item = project_page(page,key,ordinal,stage,decisions)
                        row = item['row']
                        if row['employee']:
                            employees.add(row['employee'])
                        db.execute('INSERT INTO pages VALUES (?,?,?,?,?)',
                                   (row['ref'],row['doc'],row['page'],_json(item),_json(decisions)))
                        count += 1
                if document_ids != set(info['document_hashes']):
                    raise ValueError('Incomplete Explorer document inventory')
                coverage = dict(employees=len(employees), documents=len(document_ids), pages=count)
                db.executemany('INSERT INTO metadata VALUES (?,?)',
                               [('identity',_json(_identity(info))),('coverage',_json(coverage))])
                db.commit()
                if db.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
                    raise ValueError('Invalid Explorer SQLite')
            if manifest(root, stage)['generation'] != info['generation']:
                raise ValueError('Publication changed during index build')
            os.replace(temp,path)
        finally:
            temp.unlink(missing_ok=True)
        progress.finish(details=f'pagine={count} | documenti={len(document_ids)} | output={path}')
        return dict(stage=stage,path=str(path),pages=count,reused=False)


def publish_index(root, info, documents=None, report=None):
    """An optional read model must not roll back an already committed generation."""
    try:
        return ensure_index(root,info,documents,report)
    except (OSError,ValueError,KeyError,TypeError,RuntimeError,sqlite3.Error) as exc:
        logger.warning('Explorer | indice non pubblicato | stage=%s | error=%s | eseguire rebuild_explorer_index.py',
                       info['stage'],type(exc).__name__)
        return None


@lru_cache(maxsize=12)
def _load(root, stage, ident, version, delivery_revision):
    path = index_path(root,stage)
    info = dict(stage=stage,generation=ident)
    with closing(_connect(path)) as db:
        if _metadata(db) != _identity(info):
            return None
        coverage = json.loads(db.execute('SELECT value FROM metadata WHERE key=?',('coverage',)).fetchone()[0])
        records = [json.loads(value) for value, in db.execute('SELECT payload FROM pages')]
    if len(records) != coverage['pages']:
        raise ValueError('Incomplete Explorer page index')
    return records, operational_projection(records,coverage,failures(root),manual_pages(root,stage))


def indexed_projection(root, info):
    if 'files' in info:
        return None  # historical generations use the existing receipt-bound projections
    stage = info['stage']
    path = index_path(root,stage)
    version = stamp(path)
    if version is None:
        return None
    token = revision(root,stage=stage)
    result = _load(root,stage,info['generation'],version,token)
    if stamp(path) != version or revision(root,stage=stage) != token:
        raise ValueError('Explorer index or review changed during read')
    return result


def page_decisions(root, info, ref):
    with closing(_connect(index_path(root,info['stage']))) as db:
        if _metadata(db) != _identity(info):
            raise ValueError('Explorer index generation changed')
        result = db.execute('SELECT decisions FROM pages WHERE ref=?',(ref,)).fetchone()
        if result is None:
            raise ValueError('Page missing from Explorer index')
        return json.loads(result[0])
