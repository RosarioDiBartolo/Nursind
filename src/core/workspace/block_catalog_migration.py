"""Read-only inventory migration plan and additive transactional registration."""
from contextlib import closing
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.run_manifest import read_manifest,relative_path,declared_entries
from core.workspace.block_catalog import DDL,stable_id,validate_scope,registered,catalog_active,_revision
from core.workspace.discovery import discover_lots

SCHEMA='nursind.block_catalog_plan.v1'


def plan(runs):
    runs=Path(runs).resolve(strict=True);path=runs/'.workspace.sqlite'
    if not path.is_file():raise ValueError('Central Workspace not initialized')
    with progress_operation('Catalog | inventory parity') as work:
        discovered=discover_lots(runs)
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
            db.execute('pragma query_only=on');db.execute('BEGIN')
            rev=_revision(db);managed=registered(db)
            existing_blocks={};existing_lots={}
            if catalog_active(db):
                existing_blocks={scope:ident for ident,scope in db.execute('SELECT id,scope FROM catalog_blocks')}
                existing_lots={scope:ident for ident,scope in db.execute('SELECT id,scope FROM catalog_lots')}
        blocks={};block_meta={};problems=[]
        for key,root in sorted(discovered.items()):
            scope=key.removesuffix('/artifacts');block=scope.split('/')[0]
            try:
                validate_scope(block,scope)
                bm=read_manifest(runs/block,'block')
                lm=read_manifest(root.parent,'lot')
                if bm is None or lm is None:raise ValueError('undeclared')
                if key in managed and Path(managed[key]).resolve()!=root.resolve():raise ValueError('artifact mismatch')
            except (OSError,ValueError):
                problems.append(dict(lot=key,reason='missing_or_mismatched_declaration'));continue
            bid=bm.get('id') or existing_blocks.get(block,stable_id('block',block))
            lid=lm.get('id') or existing_lots.get(scope,stable_id('lot',scope))
            if existing_blocks.get(block,bid)!=bid or existing_lots.get(scope,lid)!=lid:
                problems.append(dict(lot=key,reason='explicit_identity_conflict'));continue
            if block not in blocks:
                blocks[block]=dict(type='block',name=bm['name'],id=bid,scope=block,lots=[])
                block_meta[block]=bm
            lot=dict(lm);lot.pop('type')
            lot.update(id=lid,path=relative_path(scope).relative_to(block).as_posix(),scope=scope,workspace_lot=key,managed=key in managed)
            blocks[block]['lots'].append(lot)
        for key in sorted(set(managed)-set(discovered)):
            problems.append(dict(lot=key,reason='registered_not_declared'))
        candidates={}
        for block,b in blocks.items():
            raw=dict(block_meta[block],id=b['id'])
            raw['lots']=[{k:v for k,v in l.items() if k not in ('scope','workspace_lot','managed')} for l in b['lots']]
            try:
                entries=declared_entries(runs/block,raw)
                expected={runs/l['scope'] for l in b['lots']}
                if set(entries)!=expected:raise ValueError('Manifest parity')
            except ValueError:
                problems.append(dict(block=block,reason='candidate_parity_failed'))
                continue
            candidates[block]=raw
        data=dict(schema=SCHEMA,workspace_revision=rev,blocks=list(blocks.values()),manifests=candidates,
                  counts=dict(declared=len(discovered),managed=len(managed),problems=len(problems)),problems=problems)
        work.finish(status='partial' if problems else 'success',details=f"declared={len(discovered)} managed={len(managed)} problems={len(problems)}")
    return dict(data,identity=fingerprint(data))


def apply(runs,expected):
    """No changes to source, pages, projections, revisions or artifact files."""
    actual=plan(runs)
    if actual['identity']!=expected['identity'] or expected['identity']!=fingerprint({k:v for k,v in expected.items() if k!='identity'}):
        raise ValueError('Catalog plan stale or invalid')
    if actual['problems']:raise ValueError('Resolve inventory discrepancies before activation')
    path=Path(runs).resolve()/'.workspace.sqlite'
    with closing(sqlite3.connect(path.as_uri()+'?mode=rw',uri=True,timeout=5)) as db:
        db.execute('pragma foreign_keys=on');db.execute('BEGIN IMMEDIATE')
        if _revision(db)!=actual['workspace_revision']:raise ValueError('Workspace revision changed')
        for sql in DDL:db.execute(sql)
        # Add new declarations, but never remove or rekey historical lots.
        if catalog_active(db):
            existing=set(db.execute('select id,scope from catalog_lots'))
            desired={(l['id'],l['scope']) for b in actual['blocks'] for l in b['lots']}
            existing_blocks=set(db.execute('select id,scope from catalog_blocks'))
            desired_blocks={(b['id'],b['scope']) for b in actual['blocks']}
            if not existing<=desired or not existing_blocks<=desired_blocks:
                raise ValueError('Catalog removal or rekey requires explicit migration')
        for b in actual['blocks']:
            db.execute('insert into catalog_blocks values(?,?,?) on conflict(id) do update set name=excluded.name',(b['id'],b['scope'],b['name']))
            for l in b['lots']:
                db.execute('insert into catalog_lots values(?,?,?,?,?) on conflict(id) do update set name=excluded.name',(l['id'],b['id'],l['scope'],l['name'],l['workspace_lot']))
        db.execute("insert or replace into catalog_state values ('inventory',?)",(actual['identity'],))
        db.commit()
    return actual
