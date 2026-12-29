"""Scoped projection backup/restore and a disposable SQLite document clone."""
import base64
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from core.workspace import global_parser_replay as replay

TABLES = ('detail_projection','explorer_projection','ready_projection','document_projection')


def encode(rows):
    return [[{'bytes':base64.b64encode(v).decode()} if isinstance(v,bytes) else v for v in row] for row in rows]


def decode(rows):
    return [[base64.b64decode(v['bytes']) if isinstance(v,dict) and set(v)=={'bytes'} else v for v in row] for row in rows]


def snapshot(db, lot, document):
    result={}
    for table in TABLES:
        where='lot=? and doc=?' if table=='document_projection' else 'lot=? and ref in (select ref from pages where lot=? and doc=?)'
        args=(lot,document) if table=='document_projection' else (lot,lot,document)
        result[table]=encode(db.execute(f'SELECT * FROM {table} WHERE {where} ORDER BY 1,2',args).fetchall())
    return result


def restore(db, lot, document, saved):
    for table in TABLES:
        where='lot=? and doc=?' if table=='document_projection' else 'lot=? and ref in (select ref from pages where lot=? and doc=?)'
        args=(lot,document) if table=='document_projection' else (lot,lot,document)
        db.execute(f'DELETE FROM {table} WHERE {where}',args)
        rows=decode(saved[table])
        if rows: db.executemany(f'INSERT INTO {table} VALUES ({",".join("?" for _ in rows[0])})',rows)


def publish_scoped(ws, db, lot, result, targets, saved):
    """Keep cached sibling/Parsed bytes after the caller proves their pages equal.

    Only the two target rows receive newly calculated coverage and page state.
    An unrelated projection metadata upgrade is not part of this admission.
    """
    from core.workspace.projection import project_document, identities, proof_document
    doc,=result['documents'];key=doc['document_id']
    sources=ws._sources(db,lot,key)
    manifest=json.loads(db.execute('select manifest from lots where id=?',(lot,)).fetchone()[0])
    projected=project_document(lot,None,doc,result['decisions'],sources,include_parsed=False)
    prior_details={r[1]:r for r in decode(saved['detail_projection'])}
    prior_rows={(r[1],r[2]):r for r in decode(saved['explorer_projection'])}
    projected['details']=[r if r[1] in targets else prior_details[r[1]] for r in projected['details']]
    projected['rows']=[r if r[1] in targets else prior_rows[(r[1],r[2])] for r in projected['rows']]
    ws._write_projection(db,lot,projected,identities(manifest['document_hashes'][key],sources,
        proof_packets=proof_document(manifest,key)))


def clone_documents(workspace, destination, lot, documents):
    """Copy only the document plus its lot-wide detached history; no LIVE writes."""
    documents=tuple(documents)
    if not documents or len(documents)>3 or len(set(documents))!=len(documents): raise ValueError('documentary_clone_scope_invalid')
    placeholders=','.join('?' for _ in documents)
    destination=Path(destination)
    if destination.exists(): raise ValueError('documentary_trial_already_exists')
    destination.parent.mkdir(parents=True,exist_ok=True)
    with closing(replay.ro(Path(workspace).resolve())) as src, closing(sqlite3.connect(destination)) as dst:
        src.execute('BEGIN')
        for row in src.execute("select sql from sqlite_master where type='table' and name not like 'sqlite_%'"):
            dst.execute(row[0])
        from core.workspace.detached_history_scope import ACTION, ROLLBACK
        scopes={'metadata':('1',()),'lots':('id=?',(lot,)),
            'documents':(f'lot=? and id in ({placeholders})',(lot,*documents)), 'pages':(f'lot=? and doc in ({placeholders})',(lot,*documents)),
            'document_projection':(f'lot=? and doc in ({placeholders})',(lot,*documents)),
            'detached_sources':('lot=?',(lot,))}
        if src.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='changes'").fetchone():
            scopes['changes']=('revision=(SELECT max(revision) FROM changes WHERE lot=? AND action IN (?,?))',
                               (lot,ACTION,ROLLBACK))
        for table in ('parsed_entities','parsed_gaps','sources','detail_projection','explorer_projection','ready_projection','canonical_review_history'):
            scopes[table]=(f'lot=? and ref in (select ref from pages where lot=? and doc in ({placeholders}))',(lot,lot,*documents))
        for table,(where,args) in scopes.items():
            order='rowid' if table=='sources' else '1'
            rows=src.execute(f'SELECT * FROM {table} WHERE {where} ORDER BY {order}',args)
            first=rows.fetchone()
            if first is not None:
                sql=f'INSERT INTO {table} VALUES ({",".join("?" for _ in first)})'
                dst.execute(sql,tuple(first));dst.executemany(sql,rows)
        dst.commit()


def clone_document(workspace, destination, lot, document):
    return clone_documents(workspace,destination,lot,[document])
