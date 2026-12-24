"""Read-only Workspace snapshot and incremental anonymous feature cache."""
from collections import defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3

import numpy as np
import pymupdf
from core.drive.archive_utils import build_archive_member_id
from core.pipeline.fingerprints import fingerprint,file_digest
from core.pipeline.progress import progress_operation,current_operation
from core.tools.document_similarity_features import layout_features,visual_features

VERSION='v2'


def snapshot(db_path,block):
    with closing(sqlite3.connect(Path(db_path).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        rev=db.execute("select value from metadata where key='revision'").fetchone()[0]
        lots={l:json.loads(m).get('parser',{}).get('parser_fingerprint') for l,m in db.execute('select id,manifest from lots') if l.startswith(block+'/')}
        records=[]
        for lot in sorted(lots):
            work=current_operation()
            if work:work.set_activity(f'lot={lot} pages={len(records)}')
            sql="""select p.ref,p.doc,p.number,json_extract(p.payload,'$.geometry.layout_revision'),
            coalesce(json_extract(p.payload,'$.page_record.source_digest'),json_extract(d.payload,'$.source_digest')),
            json_extract(p.payload,'$.page_record.quality_state'),e.open_gaps,e.ai_missing,e.ready
            from pages p join documents d on d.lot=p.lot and d.id=p.doc
            left join explorer_projection e on e.lot=p.lot and e.ref=p.ref and e.stage='effective'
            where p.lot=? order by p.doc,p.number"""
            for ref,doc,num,layout,sha,state,gaps,missing,ready in db.execute(sql,(lot,)):
                records.append(dict(lot=lot,page_ref=ref,doc=doc,page=num,layout_revision=layout,
                                    source_digest=sha,parser_fingerprint=lots[lot],state=state,
                                    gaps=gaps,ai_missing=missing,ready=ready))
    return int(rev),records


def sample_indices(records, per_lot):
    by_lot=defaultdict(list)
    for i,r in enumerate(records): by_lot[r['lot']].append(i)
    return {i for ix in by_lot.values() for i in sorted(ix,key=lambda i:fingerprint(records[i]['page_ref']))[:per_lot]}


def source_pdf(doc,lot,root,sha):
    src=doc.get('source',{})
    fid=src.get('google_drive_file_id') or src.get('file_id')
    if src.get('archive_member_path') and src.get('archive_file_id'):
        fid=build_archive_member_id(src['archive_file_id'],src['archive_member_path'])
    paths=[root/'runs/.pdf-cache'/f'{sha}.pdf',root/'.nursind-server/runs/.pdf-cache'/f'{sha}.pdf']
    if fid: paths.append(root/'runs'/lot/'documents/.tasks/sources/documents'/f'{fingerprint(fid)}.pdf')
    for p in paths:
        if p.is_file() and file_digest(p)==sha:return p
    return None


def collect(records,root,cache_path,visual_indices):
    by_doc=defaultdict(list)
    for i,r in enumerate(records):by_doc[r['doc']].append(i)
    out={}
    counters=defaultdict(int)
    with closing(sqlite3.connect(cache_path)) as cache, progress_operation('Similarity | extract features',total=len(records)) as work:
        cache.execute('create table if not exists vectors (key text primary key, layout blob, forms blob, visual blob, status text)')
        def vector(b):return np.frombuffer(b,dtype=np.float32) if b else None
        for doc,indices in by_doc.items():
            path=(root/doc).resolve(); payload=None;pdf=None
            try:
                if not path.is_relative_to((root/'runs'/records[indices[0]]['lot']/'documents/docs').resolve()):raise ValueError()
                stat=path.stat()
                for i in indices:
                    r=records[i]
                    key=fingerprint([VERSION,r['page_ref'],r['layout_revision'],r['source_digest'],stat.st_size,stat.st_mtime_ns])
                    hit=cache.execute('select layout,forms,visual,status from vectors where key=?',(key,)).fetchone()
                    want=i in visual_indices
                    if hit and (not want or hit[2]):
                        out[i]=tuple(map(vector,hit[:3]));counters['cache_hit']+=1;work.advance();continue
                    try:
                        if payload is None:payload=json.loads(path.read_bytes())
                        if payload.get('extraction',{}).get('source_sha256')!=r['source_digest'] or not r['layout_revision']:raise ValueError()
                        page=next(p for p in payload['layout']['pages'] if p.get('page_no')==r['page'])
                        if fingerprint(page)!=r['layout_revision']:raise ValueError()
                        layout,forms=layout_features(page)
                        vis=None
                        if want:
                            if pdf is None:
                                source=source_pdf(payload,r['lot'],root,r['source_digest'])
                                if source:pdf=pymupdf.open(source)
                            if pdf is not None:
                                pix=pdf[r['page']-1].get_pixmap(dpi=45,colorspace=pymupdf.csGRAY,alpha=False)
                                vis=visual_features(np.frombuffer(pix.samples,dtype=np.uint8).reshape(pix.height,pix.width))
                        out[i]=(layout,forms,vis)
                        cache.execute('insert or replace into vectors values(?,?,?,?,?)',(key,*[v.tobytes() if v is not None else None for v in out[i]],'ok'))
                        counters['computed']+=1
                    except (ValueError,KeyError,TypeError,StopIteration,RuntimeError,IndexError,OSError):
                        counters['unavailable']+=1
                    work.advance()
            except (OSError,ValueError):
                counters['unavailable']+=len(indices);work.advance(len(indices))
            finally:
                if pdf is not None:pdf.close()
            cache.commit()
        work.finish(details=str(dict(counters)))
    return out,dict(counters)
