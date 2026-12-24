"""Explicit block/lot inventory. Existing operational identities are immutable."""
from contextlib import closing
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.run_manifest import relative_path

SCHEMA='nursind.blocks.v1'
DDL=(
    'CREATE TABLE IF NOT EXISTS catalog_state (key TEXT PRIMARY KEY, value TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS catalog_blocks (id TEXT PRIMARY KEY, scope TEXT NOT NULL UNIQUE, name TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS catalog_lots (id TEXT PRIMARY KEY, block_id TEXT NOT NULL REFERENCES catalog_blocks(id), scope TEXT NOT NULL UNIQUE, name TEXT NOT NULL, workspace_lot TEXT NOT NULL UNIQUE)'
)


def stable_id(kind,scope):
    # One-time bootstrap only. Preserve the resulting IDs in the central manifest.
    return kind+'-'+fingerprint([kind,scope])[:24]


def validate_scope(block,scope):
    b=relative_path(block);s=relative_path(scope)
    if len(b.parts)!=1 or len(s.parts)<2 or s.parts[0]!=b.parts[0] or s.as_posix()!=scope or b.as_posix()!=block:
        raise ValueError('Invalid block/lot scope')


def registered(db):
    return {key:artifacts for key,artifacts in db.execute("SELECT id,artifacts FROM lots WHERE id NOT LIKE ':parse:%'")}


def _revision(db):
    return db.execute("select value from metadata where key='revision'").fetchone()[0]


def catalog_active(db):
    return bool(db.execute("select 1 from sqlite_master where type='table' and name='catalog_state'").fetchone()
                and db.execute("select 1 from catalog_state where key='inventory'").fetchone())


def read_blocks(path):
    path=Path(path).resolve()
    if not path.is_file():
        return dict(schema=SCHEMA,workspace_revision=None,source='uninitialized',blocks=[])
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        rev=_revision(db);managed=registered(db);blocks={}
        if catalog_active(db):
            for ident,scope,name in db.execute('SELECT id,scope,name FROM catalog_blocks ORDER BY scope'):
                blocks[ident]=dict(id=ident,scope=scope,name=name,lots=[])
            for ident,bid,scope,name,key in db.execute('SELECT id,block_id,scope,name,workspace_lot FROM catalog_lots ORDER BY scope'):
                validate_scope(blocks[bid]['scope'],scope)
                blocks[bid]['lots'].append(dict(id=ident,scope=scope,name=name,workspace_lot=key,managed=key in managed))
            if set(managed)-{l['workspace_lot'] for b in blocks.values() for l in b['lots']}:
                raise ValueError('Registered lots absent from explicit catalog')
            source='explicit'
        else:
            # Transitional read-only view of imported rows; never discover filesystem
            # here and never call it complete before explicit catalog activation.
            for key in sorted(managed):
                scope=key.removesuffix('/artifacts')
                if '/' not in scope:continue
                block=scope.split('/')[0]
                validate_scope(block,scope)
                bid=stable_id('block',block)
                b=blocks.setdefault(bid,dict(id=bid,scope=block,name=block,lots=[]))
                b['lots'].append(dict(id=stable_id('lot',scope),scope=scope,name=scope[len(block)+1:],workspace_lot=key,managed=True))
            source='registered_only'
    return dict(schema=SCHEMA,workspace_revision=rev,source=source,blocks=list(blocks.values()))


def workspace_roots(runs):
    runs=Path(runs).resolve();path=runs/'.workspace.sqlite';catalog=read_blocks(path)
    if catalog['source']=='uninitialized':return {}
    if catalog['source']=='registered_only':
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
            roots={k:Path(v).resolve() for k,v in registered(db).items()}
        if any(not p.is_relative_to(runs) for p in roots.values()):
            raise ValueError('Registered artifact path escapes runs')
        return roots
    roots={}
    for b in catalog['blocks']:
        for lot in b['lots']:
            path=(runs/lot['scope']/'artifacts').resolve()
            if path!=runs/lot['scope']/'artifacts' or not path.is_relative_to(runs):
                raise ValueError('Catalog artifact path escapes runs')
            roots[lot['workspace_lot']]=path
    return roots
