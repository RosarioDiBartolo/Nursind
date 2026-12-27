"""Versioned, evidence-only canonical gap overlay; no delivery or entity mutation."""
from contextlib import closing
from dataclasses import asdict
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.models import Gap, SpatialAnchor, entity_id
from core.tools.expected_punch_shadow import assess_page
from core.tools.expected_punch_visual_receipts import VisualReceipts
from core.tools import expected_punch_shadow, expected_punch_region, expected_punch_effective_filter, expected_punch_visual_receipts

SCHEMA = 'nursind.geometry_gaps.v1'
REASON = 'suspected_unrecognized_punch'
QUALIFIED = 'qualified_punch_semantics_unverified'
# Native and OCR literal qualifiers must not become invented clock events.
QUALIFIER = re.compile(r'\d{1,2}[:.,]\d{2}\s*[pP+$*](?:\s|$)')


def materialize(page, assessment):
    if assessment.get('status') != 'SHADOW' or assessment.get('effective_page_sha256') != fingerprint(page):
        return []
    context = page['integration_context']
    layout = context['spatial_context']
    source = context['page']['source_digest']
    revision = page['geometry']['layout_revision']
    if fingerprint(layout) != revision or context['page'].get('source_mismatch'):
        return []
    ref = page['page_ref']
    result = []
    for item in assessment['candidates']:
        c, disposition = item['candidate'], item['disposition']
        if disposition.get('covered') or disposition.get('disposition') in ('HOLD_UNBOUND_LAYOUT', 'HOLD_UNBOUND_ROW', 'HOLD_UNCERTAIN_DATE'):
            continue
        reason = QUALIFIED if QUALIFIER.search(c['text']) else REASON
        bounds = [c['bbox'][i]/layout['width' if i % 2 == 0 else 'height'] for i in range(4)]
        if not (0 <= bounds[0] < bounds[2] <= 1 and 0 <= bounds[1] < bounds[3] <= 1):
            continue
        anchor = SpatialAnchor(revision, (c['line_id'],), tuple(c['word_indices']), (tuple(bounds),), method='layout_token')
        ident = entity_id(ref, 'gap', [SCHEMA, source, revision, c['word_indices'], c['line_id'], reason])
        gap = asdict(Gap(ident, ref, 'suspected_punch_region', None, ref,
                         reason, anchor, context['revision'], False))
        gap.update(diagnostic_only=True, delivery_blocking=False, geometry_evidence=dict(
            schema=SCHEMA, source_digest=source, layout_revision=revision, candidate=c,
            disposition=disposition, effective_page_sha256=assessment['effective_page_sha256'],
            semantic_hold=reason==QUALIFIED))
        result.append(gap)
    return list({g['gap_id']:g for g in result}.values())


def cache_path(workspace):
    return Path(workspace).with_name('.geometry-gaps.sqlite')


def cache_identity(db,revision,visual_sha):
    h=hashlib.sha256()
    for lot,ref,page_sha,gaps in db.execute('SELECT lot,ref,page_sha,gaps FROM candidate_pages ORDER BY lot,ref'):
        h.update(fingerprint([lot,ref,page_sha,gaps]).encode('ascii'))
    return fingerprint([revision,producer(),visual_sha,h.hexdigest()])


def snapshot_revision(db):
    return int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0])


@lru_cache(maxsize=1)
def producer():
    return fingerprint([file_digest(Path(module.__file__)) for module in
                        (expected_punch_shadow,expected_punch_region,expected_punch_effective_filter,expected_punch_visual_receipts)]
                       +[file_digest(Path(__file__))])


def source_witness(db,lot,ref):
    db.row_factory=sqlite3.Row
    sources=[dict(x) for x in db.execute('SELECT rowid,* FROM sources WHERE lot=? AND ref=? ORDER BY rowid',(lot,ref))]
    detached={x[0] for x in db.execute('SELECT id FROM detached_sources WHERE lot=?',(lot,))}
    db.row_factory=None
    return sources,detached,fingerprint([sources,sorted(detached)])


def assess_bound(page,visual,db,lot,ref):
    context=page['integration_context']
    fresh=assess_page(page,context['page']['source_digest'],page['geometry']['layout_revision'])
    witness=None
    if visual and fresh.get('candidates'):
        sources,detached,witness=source_witness(db,lot,ref)
        for item in fresh['candidates']:
            if item['disposition']['covered']:continue
            proof=visual.classify(lot,ref,context['spatial_context'],page,item['candidate'],sources,detached)
            if proof:item['disposition']=proof
    return fresh,witness


def generate(workspace, output, revision, records, *, visual_ledger=None, visual_sha=None):
    """Build fresh cache from sealed full census. Never modify Workspace.
    Recompute candidate verdicts on exact frozen detail to prevent fabricated admissions.
    """
    workspace, output = Path(workspace).resolve(), Path(output).resolve()
    if output.exists() or workspace == output:
        raise ValueError('fresh geometry cache required')
    output.parent.mkdir(parents=True, exist_ok=True)
    if bool(visual_ledger)!=bool(visual_sha):raise ValueError("visual ledger and SHA required")
    visual=VisualReceipts(visual_ledger,visual_sha,workspace.parent) if visual_ledger else None
    with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro', uri=True)) as src, closing(sqlite3.connect(output)) as dst:
        src.execute('BEGIN')
        if snapshot_revision(src) != revision:
            raise ValueError('stale geometry census')
        dst.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE candidate_pages(lot TEXT,ref TEXT,page_sha TEXT NOT NULL,gaps TEXT NOT NULL,count INTEGER NOT NULL,PRIMARY KEY(lot,ref)); CREATE TABLE census(lot TEXT,ref TEXT,detail_sha TEXT,status TEXT,source_witness TEXT,PRIMARY KEY(lot,ref));')
        scanned = count = 0
        for record in records:
            lot, ref = record['lot'], record['ref']
            raw = src.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            if raw is None:raise ValueError('geometry census page missing')
            dst.execute('INSERT INTO census VALUES(?,?,?,?,?)',(lot,ref,hashlib.sha256(raw[0]).hexdigest(),record['status'],None))
            scanned += 1
            if not record.get('candidates'):
                continue
            if raw is None:
                raise ValueError('geometry candidate missing from Workspace')
            page = json.loads(zlib.decompress(raw[0]))['page']
            digest = fingerprint(page)
            if digest != record.get('effective_page_sha256'):
                raise ValueError('geometry candidate input changed')
            fresh,witness=assess_bound(page,visual,src,lot,ref)
            if witness:dst.execute('UPDATE census SET source_witness=? WHERE lot=? AND ref=?',(witness,lot,ref))
            # External ledger suppressions are never trusted from arbitrary supplied data.
            gaps = materialize(page,fresh)
            if gaps:
                dst.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',(lot,ref,digest,json.dumps(gaps,ensure_ascii=False),len(gaps)))
                count += len(gaps)
        expected = src.execute('SELECT count(*) FROM detail_projection').fetchone()[0]
        if scanned != expected:
            raise ValueError('full distinct geometry census required')
        dst.executemany('INSERT INTO metadata VALUES(?,?)',[('schema',SCHEMA),('revision',str(revision)),('scanned',str(scanned)),('gaps',str(count)),('producer',producer()),('visual_sha',visual_sha or ''),('identity',cache_identity(dst,revision,visual_sha))])
        with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro',uri=True)) as check:
            if snapshot_revision(check) != revision:
                raise ValueError('Workspace changed during geometry cache generation')
        dst.commit()
    return dict(revision=revision,scanned=scanned,gaps=count)


def refresh(workspace, previous, output, revision, *, visual_ledger=None, visual_sha=None):
    """Incrementally re-evaluate changed/new detail rows; never use stale status.
    Reuse exact unchanged bytes and (when applicable) exact active source witness.
    """
    workspace,previous,output=map(lambda x:Path(x).resolve(),(workspace,previous,output))
    if output.exists() or output in (workspace,previous):
        raise ValueError('fresh geometry cache required')
    if bool(visual_ledger)!=bool(visual_sha):raise ValueError('visual ledger and SHA required')
    visual=VisualReceipts(visual_ledger,visual_sha,workspace.parent) if visual_ledger else None
    output.parent.mkdir(parents=True,exist_ok=True)
    with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(previous.as_uri()+'?mode=ro',uri=True)) as old, closing(sqlite3.connect(output)) as dst:
        src.execute('BEGIN')
        metadata=dict(old.execute('SELECT key,value FROM metadata'))
        if metadata.get('schema')!=SCHEMA or metadata.get('producer')!=producer() or metadata.get('visual_sha')!=(visual_sha or ''):
            raise ValueError('Geometry cache producer or receipt changed; full census required')
        if snapshot_revision(src)!=revision or int(metadata['revision'])>revision:
            raise ValueError('stale geometry refresh revision')
        if old.execute('SELECT count(*) FROM census').fetchone()[0]!=int(metadata['scanned']):
            raise ValueError('incomplete previous census')
        dst.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE candidate_pages(lot TEXT,ref TEXT,page_sha TEXT NOT NULL,gaps TEXT NOT NULL,count INTEGER NOT NULL,PRIMARY KEY(lot,ref)); CREATE TABLE census(lot TEXT,ref TEXT,detail_sha TEXT,status TEXT,source_witness TEXT,PRIMARY KEY(lot,ref));')
        scanned=reused=changed=new=0
        for lot,ref,raw in src.execute('SELECT lot,ref,payload FROM detail_projection ORDER BY lot,ref'):
            scanned+=1
            sha=hashlib.sha256(raw).hexdigest()
            prior=old.execute('SELECT detail_sha,status,source_witness FROM census WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            witness=None
            unchanged=prior and prior[0]==sha
            if unchanged and prior[2]:
                _,_,witness=source_witness(src,lot,ref)
                unchanged=witness==prior[2]
            if unchanged:
                dst.execute('INSERT INTO census VALUES(?,?,?,?,?)',(lot,ref,*prior))
                previous_row=old.execute('SELECT page_sha,gaps,count FROM candidate_pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
                if previous_row:dst.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',(lot,ref,*previous_row))
                reused+=1
                continue
            changed+=1
            new+=int(prior is None)
            try:
                page=json.loads(zlib.decompress(raw))['page']
                if page.get('page_ref')!=ref:raise ValueError('page_ref changed')
                fresh,witness=assess_bound(page,visual,src,lot,ref)
                gaps=materialize(page,fresh)
                status=fresh['status']
                if gaps:dst.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',(lot,ref,fingerprint(page),json.dumps(gaps,ensure_ascii=False),len(gaps)))
            except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError,zlib.error):
                status='HOLD_MALFORMED_PAGE'
            dst.execute('INSERT INTO census VALUES(?,?,?,?,?)',(lot,ref,sha,status,witness))
        count=dst.execute('SELECT coalesce(sum(count),0) FROM candidate_pages').fetchone()[0]
        # Distinguish deleted pages from newly added pages.
        removed=int(metadata['scanned'])-(scanned-new)
        dst.executemany('INSERT INTO metadata VALUES(?,?)',[('schema',SCHEMA),('revision',str(revision)),('scanned',str(scanned)),('gaps',str(count)),('producer',producer()),('visual_sha',visual_sha or ''),('identity',cache_identity(dst,revision,visual_sha))])
        with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro',uri=True)) as check:
            if snapshot_revision(check)!=revision:raise ValueError('Workspace changed during geometry refresh')
        dst.commit()
    return dict(revision=revision,scanned=scanned,gaps=count,reused=reused,changed=changed,new=new,removed=removed)


def attach(db, revision):
    """Attach the exact snapshot for SQL filtering; stale caches never match."""
    databases={row[1]:row[2] for row in db.execute('PRAGMA database_list')}
    if not databases.get('main'):return 'missing'
    path = cache_path(databases['main'])
    if not path.is_file():
        return 'missing'
    try:
        if 'geometry_gaps' not in databases:
            db.execute('ATTACH DATABASE ? AS geometry_gaps',(path.resolve().as_uri()+'?mode=ro',))
        metadata = dict(db.execute('SELECT key,value FROM geometry_gaps.metadata'))
    except sqlite3.Error:
        return 'stale'
    if metadata.get('schema') != SCHEMA or metadata.get('revision') != str(revision) or metadata.get('producer')!=producer():
        return 'stale'
    return 'current'


def generation(db):
    return db.execute("SELECT value FROM geometry_gaps.metadata WHERE key='identity'").fetchone()[0]


def page_gaps(db, lot, page, revision):
    status = attach(db,revision)
    if status != 'current':
        return status,[]
    row = db.execute('SELECT page_sha,gaps FROM geometry_gaps.candidate_pages WHERE lot=? AND ref=?',(lot,page['page_ref'])).fetchone()
    if not row:
        return status,[]
    if row[0] != fingerprint(page):
        return 'stale',[]
    return status,json.loads(row[1])


def items(gaps, layout, valid):
    """Explorer semantic gap items, separate from functional and delivery state."""
    out=[]
    for gap in gaps:
        boxes = [[x*layout['width' if i%2==0 else 'height'] for i,x in enumerate(b)]
                 for b in gap['anchor']['boxes']] if valid else []
        out.append(dict(id=gap['gap_id'],kind='semantic_gap',label=gap['reason']+' - OPEN',
                        anchor_status='anchored',gap_status='OPEN',resolved_by=[],origin='gap',
                        detail=gap,entity_hash=fingerprint(gap),boxes=boxes,point=None,bbox=boxes[0] if boxes else None,
                        priority='medium',diagnostic_only=True))
    return out
