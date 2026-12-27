"""Read-only all-page visual census with per-page immutable checkpoint receipts."""
import argparse
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
import zlib
import cv2
import pymupdf
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, code_digest
from core.punch_coverage.contract import Identity
from core.punch_coverage.visual import render
from core.punch_coverage.visual_coverage import inspect, POLICY


def _readonly(path):
    db=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=20)
    db.execute('PRAGMA query_only=ON')
    return db


def _revision(db):return db.execute("select value from metadata where key='revision'").fetchone()[0]


def _stamp(path):
    s=path.stat();return s.st_size,s.st_mtime_ns,s.st_ino


def _source(store,digest,verified):
    path=store.path(digest)
    stamp=_stamp(path)
    if stamp[0]>128*1024*1024:raise ValueError('pdf_byte_budget')
    if verified.get(digest)!=stamp:
        if store.resolve(digest)!=path:raise ValueError('source_hash_mismatch')
        if _stamp(path)!=stamp:raise ValueError('source_changed')
        verified[digest]=stamp
    return path,stamp


def _process(lot,ref,page,store,verified):
    rec=page['page_record']; context=page.get('integration_context') or {}; layout=context.get('spatial_context') or {}; geom=page.get('geometry') or {}
    digest=rec.get('source_digest'); n=int(rec['page_no']); layout_revision=geom.get('layout_revision')
    if rec.get('source_mismatch') or context.get('page',{}).get('source_digest')!=digest:raise ValueError('source_identity_unbound')
    path,stamp=_source(store,digest,verified); angle=geom.get('rotation_ccw')
    bound=bool(layout and layout_revision and angle in (0,90,180,270) and layout.get('rotation_ccw')==angle and fingerprint(layout)==layout_revision and int(layout.get('page_no',0))==n)
    if bound:w,h=layout['width'],layout['height']
    else:
        angle=0
        with pymupdf.open(path) as pdf:
            if not 1<=n<=len(pdf):raise ValueError('invalid_page')
            rect=pdf[n-1].rect;w,h=rect.width,rect.height
    identity=Identity(fingerprint([lot,ref]),digest,layout_revision or fingerprint(layout),n,angle,w,h)
    gray,blank,dpi=render(path,identity)
    if _stamp(path)!=stamp:raise ValueError('source_changed')
    provisional=bool(not bound and layout and layout_revision and fingerprint(layout)==layout_revision and angle==0 and abs(float(layout.get('width',0))-w)<=1 and abs(float(layout.get('height',0))-h)<=1 and int(layout.get('page_no',0))==n)
    report=inspect(identity,layout,gray,dpi,entities=page['entities'],frame_bound=bound,provisional=provisional)
    report.update(dpi=dpi,raster_sha256=sha256(gray.tobytes()).hexdigest(),pdf_content_absent=blank)
    return report


def run(runs,out,revision,block,limit=None):
    runs=runs.resolve();out=out.resolve(); dstroot=(runs/'diagnostics').resolve()
    if not out.is_relative_to(dstroot) or out.suffix!='.sqlite' or out.is_symlink():raise ValueError('require_diagnostics_sqlite')
    out.parent.mkdir(parents=True,exist_ok=True)
    store=PDFSources(runs/'sources'); verified={}; cv2.setNumThreads(1)
    producer=code_digest([Path(__file__),Path(__file__).with_name('visual_coverage.py'),Path(__file__).with_name('visual.py'),Path(__file__).with_name('missing_token_geometry.py'),Path(__file__).with_name('inventory.py'),Path(__file__).with_name('missing_token_shadow.py')]); seal=dict(policy=POLICY,revision=revision,block=block,producer=producer)
    with closing(_readonly(runs/'.workspace.sqlite')) as src, closing(sqlite3.connect(out,timeout=20)) as dst:
        if _revision(src)!=revision:raise ValueError('workspace_revision_changed')
        dst.executescript('CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE IF NOT EXISTS pages(lot TEXT,ref TEXT,status TEXT,detail_sha TEXT,payload BLOB,elapsed_ms INTEGER,PRIMARY KEY(lot,ref));')
        rec=dst.execute("select value from meta where key='seal'").fetchone()
        if rec and json.loads(rec[0])!=seal:raise ValueError('journal_identity_mismatch')
        with dst:dst.execute('INSERT OR IGNORE INTO meta VALUES (?,?)',('seal',json.dumps(seal)))
        where='d.lot LIKE ?' if block else '1=1'; args=(block+'/%',) if block else ()
        total=src.execute('select count(*) from detail_projection d where '+where,args).fetchone()[0]
        if not total:raise ValueError('empty_scope')
        finished=set(dst.execute('select lot,ref from pages')); counts=Counter(dict(dst.execute('select status,count(*) from pages group by status'))); processed=0; started=time.monotonic()
        cursor=('', '')
        while not limit or processed<limit:
            src.execute('BEGIN')
            if _revision(src)!=revision:raise ValueError('workspace_revision_changed')
            rows=src.execute('select d.lot,d.ref,d.payload from detail_projection d where '+where+' AND (d.lot,d.ref)>(?,?) order by d.lot,d.ref limit 32',(*args,*cursor)).fetchall();src.rollback()
            if not rows:break
            for lot,ref,raw in rows:
                cursor=(lot,ref)
                if cursor in finished:continue
                if limit and processed>=limit:break
                t=time.monotonic(); detail_sha=sha256(raw).hexdigest()
                try:
                    page=json.loads(zlib.decompress(raw))['page']; result=_process(lot,ref,page,store,verified)
                except (ValueError,TypeError,KeyError,IndexError,OSError,RuntimeError,cv2.error) as exc:
                    result=dict(status='HOLD',error=str(exc) if isinstance(exc,ValueError) and len(str(exc))<120 else type(exc).__name__,coverage_complete_claimed=False)
                if _revision(src)!=revision:raise ValueError('workspace_revision_changed')
                packed=zlib.compress(json.dumps(result,ensure_ascii=False,allow_nan=False).encode(),3)
                with dst:dst.execute('insert into pages values(?,?,?,?,?,?)',(lot,ref,result['status'],detail_sha,packed,round((time.monotonic()-t)*1000)))
                finished.add(cursor);counts[result['status']]+=1;processed+=1
                if processed%50==0:print(f'visual {len(finished)}/{total} {dict(counts)}; {processed/(time.monotonic()-started):.2f} pages/s',flush=True)
        status='COMPLETE' if len(finished)==total else 'INCOMPLETE'
        summary=dict(status=status,expected=total,processed=len(finished),counts=dict(counts),seconds=round(time.monotonic()-started,2),new_ocr_calls=0,canonical_changes=0,coverage_complete_claimed=False)
        with dst:dst.execute('insert or replace into meta values(?,?)',('summary',json.dumps(summary)))
        print(json.dumps(summary),flush=True);return summary


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runs',type=Path,default=Path('runs'));p.add_argument('--out',type=Path,required=True);p.add_argument('--revision',type=int,required=True);p.add_argument('--block',choices=['Blocco 1','Blocco 2-input']);p.add_argument('--limit',type=int);a=p.parse_args(argv)
    if a.limit is not None and a.limit<=0:p.error('limit must be positive')
    run(a.runs,a.out,a.revision,a.block,a.limit)

if __name__=='__main__':main()

