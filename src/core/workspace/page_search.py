"""Identity lookup shared by local searches and read-only Explorer resolution."""
import json
import sqlite3
from pathlib import Path
from contextlib import closing


def page_identity(db, lot, ref):
    row = db.execute('''SELECT p.payload,d.payload,l.manifest,json_extract(e.payload,'$.doc'),p.number FROM pages p
               JOIN documents d ON d.lot=p.lot AND d.id=p.doc JOIN lots l ON l.id=p.lot
               LEFT JOIN explorer_projection e ON e.lot=p.lot AND e.ref=p.ref AND e.stage='parsed'
               WHERE p.lot=? AND p.ref=?''', (lot,ref)).fetchone()
    if row is None:
        raise KeyError('unknown_page')
    page, doc, manifest = map(json.loads,row[:3])
    return dict(lot=lot,page_ref=ref,layout_revision=page.get('geometry',{}).get('layout_revision'),
                source_digest=page.get('page_record',{}).get('source_digest') or page.get('source_digest') or doc.get('source_digest'),
                parser_fingerprint=manifest.get('parser',{}).get('parser_fingerprint'),doc=row[3],page=row[4])


def search(path, block, lots, query):
    lots = sorted(set(lots))
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        revision = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]
        if not lots:
            raise ValueError('No Workspace lots selected')
        # Deny all mutation, attachment, extension, pragma and other non-query opcodes.
        allowed = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE}
        def authorize(action, arg1, arg2, *_):
            if action not in allowed or (action == sqlite3.SQLITE_FUNCTION and arg2.lower() == 'load_extension'):
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        db.set_authorizer(authorize)
        rows = db.execute(query)
        if not {'lot','page_ref'} <= {col[0] for col in rows.description or []}:
            raise ValueError('SQL must return lot and page_ref')
        hits = {}
        for row in rows:
            key = row['lot'],row['page_ref']
            if key[0] not in lots:
                raise ValueError('Query returned page outside the selected scope')
            evidence = {k: row[k] for k in row.keys() if k not in ('lot','page_ref') and isinstance(row[k], (int,float))}
            if key in hits:
                if hits[key]['evidence'] != evidence:
                    raise ValueError('Conflicting evidence for duplicate page')
                continue
            try:
                item = page_identity(db,*key)
            except KeyError:
                raise ValueError('Query returned unknown page') from None
            item.pop('doc'); item.pop('page'); item['evidence'] = evidence
            if any(not isinstance(item[k],str) or not item[k] for k in ('layout_revision','source_digest','parser_fingerprint')):
                raise ValueError('Canonical page identity incomplete; refresh Parsed before exporting')
            hits[key] = item
        return dict(schema='nursind.page_search.v1', title='Ricerca pagine', scope=dict(block=block,lots=lots),
                    workspace_revision=revision, groups=[dict(id='search',label='Risultati della ricerca',status='suspected',
                    query=dict(language='sql',text=query,parameters={}),pages=[hits[k] for k in sorted(hits)])])
