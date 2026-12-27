"""Durable isolated audit journal; stable page identity and incremental receipts."""
import json
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import code_digest,fingerprint
from core.workspace.global_parser_replay import need

SCHEMA='nursind.pipeline_audit.v1'


def dump(obj):return json.dumps(obj,ensure_ascii=False,separators=(',',':'),sort_keys=True)


def code_policy():
    return code_digest(Path(__file__).parent.glob('*.py'))


def initialize(path,identity):
    path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path)
    db.execute('PRAGMA foreign_keys=ON')
    db.executescript("""
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS datasets(dataset_id TEXT PRIMARY KEY,payload TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS exposures(case_key TEXT PRIMARY KEY,source_digest TEXT NOT NULL,doc_key TEXT NOT NULL,payload TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS pages(lot TEXT,ref TEXT,input_sha TEXT NOT NULL,cohort TEXT NOT NULL,
      source_digest TEXT,layout_revision TEXT,status TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(lot,ref));
    CREATE TABLE IF NOT EXISTS findings(finding_id TEXT PRIMARY KEY,lot TEXT,ref TEXT,primary_cause TEXT,
      confidence TEXT,payload TEXT NOT NULL,FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref) ON DELETE CASCADE);
    CREATE INDEX IF NOT EXISTS finding_page ON findings(lot,ref);
    CREATE INDEX IF NOT EXISTS finding_cause ON findings(primary_cause,confidence);
    CREATE TABLE IF NOT EXISTS signatures(lot TEXT,ref TEXT,signature_id TEXT,count INTEGER,status TEXT,payload TEXT NOT NULL,
      PRIMARY KEY(lot,ref,signature_id),FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref) ON DELETE CASCADE);
    CREATE INDEX IF NOT EXISTS signature_id_index ON signatures(signature_id,status);
    CREATE TABLE IF NOT EXISTS review_exports(lot TEXT,ref TEXT,status TEXT,payload TEXT NOT NULL,
      PRIMARY KEY(lot,ref),FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref) ON DELETE CASCADE);
    """)
    row=db.execute("select value from meta where key='identity'").fetchone()
    if row:
        need(json.loads(row[0])==identity,'audit_identity_or_policy_changed_new_output_required')
    else:
        db.execute("insert into meta values('identity',?)",(dump(identity),));db.commit()
    return db


def registry(db,datasets,exposure):
    for d in datasets:db.execute('insert or ignore into datasets values(?,?)',(d['manifest_id'],dump(d)))
    for e in exposure:
        case=fingerprint([e['dataset_id'],e['sample_id']])
        db.execute('insert or ignore into exposures values(?,?,?,?)',(case,e['source_digest'],e['doc_key'],dump(e)))
    db.commit()


def existing(db,lot,ref):
    row=db.execute('select input_sha from pages where lot=? and ref=?',(lot,ref)).fetchone()
    return row[0] if row else None


def persist(db,page,findings,signatures,review):
    lot,ref=page['lot'],page['ref']
    args=(lot,ref,page['input_sha'],page['cohort'],page.get('source_digest'),page.get('layout_revision'),
          page['status'],dump(page))
    # Changed upstream availability replaces the derived page projection atomically,
    # never modifies prior independent gold or receipt sources.
    # Caller commits bounded transactions (at most 50 pages); crash resumes
    # from the last durable chunk, without canonical or producer writes.
    db.execute('delete from pages where lot=? and ref=?',(lot,ref))
    db.execute('insert into pages values(?,?,?,?,?,?,?,?)',args)
    db.executemany('insert into findings values(?,?,?,?,?,?)',
        [(f['finding_id'],lot,ref,f['primary'],f['confidence'],dump(f)) for f in findings])
    db.executemany('insert into signatures values(?,?,?,?,?,?)',
        [(lot,ref,s['signature_id'],s['count'],s['status'],dump(s)) for s in signatures])
    if review:db.execute('insert into review_exports values(?,?,?,?)',(lot,ref,review['status'],dump(review)))


def update_meta(db,key,value):
    with db:db.execute('insert or replace into meta values(?,?)',(key,dump(value)))


def verify_upstream_transition(db,current):
    """Append availability only; changing a producer seal requires a new audit."""
    row=db.execute("select value from meta where key='upstream'").fetchone()
    if not row:return
    previous=json.loads(row[0])
    for component in ('visual','replay'):
        now={fingerprint(x['seal']):x for x in current[component]}
        for original in previous[component]:
            match=now.get(fingerprint(original['seal']))
            need(match is not None and match['rows']>=original['rows'],
                 'audit_upstream_seal_or_watermark_changed')
    if previous.get('geometry'):
        need(previous['geometry']==current.get('geometry'),'audit_geometry_seal_changed')
    if previous.get('obligations'):
        a,b=previous['obligations'],current.get('obligations')
        need(b and a['seal']==b['seal'] and b['rows']>=a['rows'],'audit_obligation_seal_changed')
