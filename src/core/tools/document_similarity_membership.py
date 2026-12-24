"""Publish a small queryable, immutable-derived membership sidecar."""
import os
from pathlib import Path
from contextlib import closing
import sqlite3
import tempfile
from core.tools.benchmark_storage import receipt
from core.pipeline.progress import progress_operation

SCHEMA='nursind.document_similarity_membership.v1'


def build_membership(folder):
    folder=Path(folder)
    report=receipt(folder/'report.json','nursind.document_similarity.v1')
    search=receipt(folder/'page-search.json','nursind.page_search.v1')
    revision=report['workspace_revision']
    if revision!=search['workspace_revision']:raise ValueError('Membership revision mismatch')
    groups={g['id']:g for g in report['layout']['groups'] if g['id']!='noise'}
    if len(groups)!=report['layout']['clusters']:raise ValueError('Cluster count mismatch')
    fd,name=tempfile.mkstemp(prefix='membership-',suffix='.sqlite',dir=folder)
    os.close(fd);staged=Path(name)
    total=0
    try:
        with closing(sqlite3.connect(staged)) as db,progress_operation('Similarity | publish membership',total=len(search['groups'])) as work:
            db.executescript('''create table metadata(key text primary key,value text not null);
            create table groups(id text primary key,label text not null,count integer not null,cohesion real not null);
            create table membership(lot text not null,page_ref text not null,layout_revision text not null,
            source_digest text not null,parser_fingerprint text not null,group_id text not null references groups(id),
            similarity real not null,primary key(lot,page_ref));
            create index membership_group on membership(group_id,lot,page_ref);''')
            db.execute('pragma foreign_keys=on')
            db.executemany('insert into metadata values (?,?)',[
                ('schema',SCHEMA),('block',search['scope']['block']),('workspace_revision',str(revision)),
                ('report_identity',report['identity']),('search_identity',search['identity'])])
            seen=set()
            for group in search['groups']:
                gid=group['id'];g=groups.get(gid)
                if g is None or gid in seen: raise ValueError('Unknown or duplicate cluster')
                seen.add(gid); members=set(g['members'])
                db.execute('insert into groups values(?,?,?,?)',(gid,group['label'],g['count'],g['cohesion']))
                rows=[]
                for p in group['pages']:
                    if p['page_ref'] not in members or p['lot'] not in search['scope']['lots']:raise ValueError('Foreign page')
                    identities=[p[k] for k in ('lot','page_ref','layout_revision','source_digest','parser_fingerprint')]
                    if not all(isinstance(v,str) and v for v in identities):raise ValueError('Incomplete identity')
                    score=p['evidence']['centroid_similarity']
                    if not isinstance(score,(float,int)) or not 0<=score<=1:raise ValueError('Invalid similarity')
                    rows.append((*identities,gid,score))
                db.executemany('insert into membership values(?,?,?,?,?,?,?)',rows)
                total+=len(rows);work.advance()
            db.commit()
            if db.execute('pragma integrity_check').fetchone()!=('ok',):raise ValueError('Invalid membership sidecar')
            work.finish(details=f'groups={len(seen)} members={total}')
        os.replace(staged,folder/'membership.sqlite')
    finally:
        staged.unlink(missing_ok=True)
    return total
