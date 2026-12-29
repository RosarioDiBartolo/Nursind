"""Read an immutable, page-bound Medium OCR receipt and its frozen parser replay.
No OCR, parsing, promotion or Workspace mutation occurs in this endpoint.
"""
from contextlib import closing
from functools import lru_cache
import gzip
import json
import math
from pathlib import Path
import re
import sqlite3
import zlib
from collections import Counter

from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace.attendance_medium import archive_index

SCHEMA = 'nursind.ocr_readings_api.v1'
MAX_RECEIPT = 32 * 1024 * 1024
MAX_REPLAY = 64 * 1024 * 1024
MAX_ITEMS = 20000
HEX = re.compile(r'^[a-f0-9]{64}$')


def _db(path):
    conn = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True, timeout=1)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA query_only=ON')
    return conn


@lru_cache(maxsize=2)
def _index(root, manifest_stamp, scope_stamp):
    return archive_index(root)


def _stamp(path):
    s=path.stat();return s.st_size,s.st_mtime_ns


def _box(raw, normalized=False):
    if not isinstance(raw, (tuple,list)) or len(raw)!=4 or any(type(x) not in (int,float) or not math.isfinite(x) for x in raw):return None
    if not raw[0]<raw[2] or not raw[1]<raw[3] or (normalized and any(x<0 or x>1 for x in raw)):return None
    return list(raw)


def _norm(raw,w,h):
    b=_box(raw)
    if not b:return None
    return _box([b[0]/w,b[1]/h,b[2]/w,b[3]/h],True)


def _bounded_gzip(path):
    with gzip.open(path,'rb') as f:raw=f.read(MAX_RECEIPT+1)
    if len(raw)>MAX_RECEIPT:raise ValueError('receipt_too_large')
    return json.loads(raw)


def _replay_json(raw):
    d=zlib.decompressobj();v=d.decompress(raw,MAX_REPLAY+1)
    if not d.eof or d.unconsumed_tail or d.unused_data or len(v)>MAX_REPLAY:raise ValueError('replay_too_large')
    return json.loads(v)


def _parser(root,lot,doc,ref,number,sha,receipt_id,layout_revision,w,h):
    path=root/'parser-incremental-v1'/'replay.sqlite'
    if not path.is_file() or path.resolve()!=path:return None
    with closing(_db(path)) as db:
        row=db.execute('SELECT s.* FROM latest l JOIN snapshots s ON s.lot=l.lot AND s.doc=l.doc AND s.signature=l.signature WHERE s.lot=? AND s.doc=?',(lot,doc)).fetchone()
    if not row or row['status']!='REPLAYED':return None
    m=json.loads(row['metrics']);ids=json.loads(row['receipt_ids'])
    if m.get('source')!=sha or [number,receipt_id] not in ids or m.get('publication')!='PROPOSAL_ONLY':return None
    rec=next((x for x in m['records'] if x.get('ref')==ref and x.get('selected') and x.get('receipt')==receipt_id),None)
    if not rec or rec.get('new_layout')!=layout_revision:return None
    result=dict(revision=row['rev'],metrics=rec['metrics'],plus=rec['plus'],minus=rec['minus'],items=[],layout_bound=False)
    try:
        candidate=_replay_json(row['candidate'])
        if candidate['source_digest']!=sha:return result
        page=next(x for x in candidate['pages'] if x['page_ref']==ref)
        plus=Counter({tuple(k):n for k,n in rec['plus']}); events=Counter((e.get('value',{}).get('event_ts','')[:10],e.get('value',{}).get('event_time_hhmm'),e.get('value',{}).get('event_kind')) for e in page['entities'] if e['type']=='event')
        kinds={'period':'semantic_period','daily_row':'semantic_daily_row','date':'semantic_date','event':'semantic_event','table':'semantic_table','column':'semantic_column'}
        for e in page['entities']:
            kind=kinds.get(e['type']); anchor=e.get('anchor',{});v=e.get('value',{})
            if not kind or anchor.get('layout_revision')!=layout_revision:continue
            boxes=[b for a in anchor.get('boxes',[]) if (b:=_box(a,True))]
            if not boxes:continue
            key=(v.get('event_ts','')[:10],v.get('event_time_hhmm'),v.get('event_kind'))
            new=kind=='semantic_event' and plus.get(key,0)>0 and events[key]==1
            label=(f"{v.get('event_ts','')} {v.get('event_kind','')}" if kind=='semantic_event' else str(v.get('date') or v.get('expected_date') or v.get('label') or kind))
            if kind == 'semantic_period' and v.get('year') and isinstance(v.get('month'), int):
                label = f"{v['year']}-{v['month']:02d}"
            result['items'].append(dict(id=e['id'],kind=kind,label=label[:180],boxes=boxes,new_candidate=new))
        for g in page.get('gaps',[]):
            a=g.get('anchor',{});boxes=[b for raw in a.get('boxes',[]) if (b:=_box(raw,True))]
            if a.get('layout_revision')==layout_revision and boxes:result['items'].append(dict(id=g['id'],kind='semantic_gap',label=str(g.get('reason') or g.get('type') or 'Lacuna')[:180],boxes=boxes,new_candidate=False))
        result['layout_bound']=True
    except (ValueError,TypeError,KeyError,StopIteration,zlib.error):pass
    return result


def _reading(workspace,block,revision,q):
    lot,ref=q.get('lot'),q.get('ref')
    if not isinstance(lot,str) or not lot.startswith(block+'/') or not isinstance(ref,str) or len(ref)>4096:raise ValueError('invalid_page')
    root=workspace.parent/'diagnostics'/'ocr-v6-medium-20261228'
    base=dict(schema=SCHEMA,publication='DIAGNOSTIC_ONLY',workspace_revision=revision,lot=lot,ref=ref)
    with closing(_db(workspace)) as db:
        row=db.execute('SELECT p.number,p.doc,d.payload FROM pages p JOIN documents d ON p.lot=d.lot AND p.doc=d.id WHERE p.lot=? AND p.ref=?',(lot,ref)).fetchone()
    if not row:return dict(base,status='UNAVAILABLE')
    sha=json.loads(row['payload']).get('source_digest');number=row['number']
    if not isinstance(sha,str) or not HEX.fullmatch(sha) or type(number) is not int or number<1:return dict(base,status='UNAVAILABLE')
    base.update(source_sha256=sha,page=number)
    if not root.is_dir() or root.resolve()!=root:return dict(base,status='NOT_RUN')
    file=root/'pages'/sha/f'{number:05d}.json.gz'
    if not file.is_file():return dict(base,status='NOT_RUN')
    if file.resolve()!=file:return dict(base,status='UNAVAILABLE')
    try:
        _,rows,scope=_index(root,_stamp(root/'manifest.jsonl.gz'),_stamp(root/'kaggle-plan-b'/'review-exclusion-20261228.json'))
        source=rows[(sha,number)]
        if lot not in {a['lot'] for a in source['aliases']}:raise ValueError('alias_unbound')
        value=_bounded_gzip(file);seal=value.pop('receipt_sha256')
        if fingerprint(value)!=seal or value['schema']!='nursind.diagnostic_page_ocr.v1' or value['pdf_sha256']!=sha or value['physical_page']!=number or value['input_manifest_row_sha256']!=fingerprint(source) or value['producer_sha256']!=fingerprint(value['producer']):raise ValueError('receipt_invalid')
        layout,=value['layout']['pages'];frame=value['frame'];w,h=layout['width'],layout['height'];rot=frame['rotation_ccw'];pdfw,pdfh=frame['pdf_display_points']
        if not all(type(n) in (int,float) and math.isfinite(n) and n>0 for n in (w,h,pdfw,pdfh)) or layout['page_no']!=number or rot not in (0,90,180,270) or layout['rotation_ccw']!=rot or [w,h]!=frame['oriented_points'] or [w,h]!=([pdfh,pdfw] if rot in (90,270) else [pdfw,pdfh]) or not HEX.fullmatch(frame['original_rgb_sha256']):raise ValueError('frame_invalid')
        digest=fingerprint(layout);items=[]
        for word in layout['words']:
            box=_norm([word[k] for k in ('x0','y0','x1','y1')],w,h)
            if box:items.append(dict(id=f"word:{word['word_index']}",kind='words',label=str(word['text'])[:500],bbox=box,confidence=word.get('confidence')))
        for line in layout['lines']:
            box=_norm([line[k] for k in ('x0','y0','x1','y1')],w,h)
            if box:items.append(dict(id=f"line:{line['line_id']}",kind='lines',label=str(line['text'])[:500],bbox=box))
        if len(items)>MAX_ITEMS:raise ValueError('items_too_large')
        parser=_parser(root,lot,row['doc'],ref,number,sha,seal,digest,w,h)
        return dict(base,status='AVAILABLE',engine='PP-OCRv6 Medium',receipt_sha256=seal,layout_revision=digest,rotation_ccw=rot,width=w,height=h,source_scope=scope.get('decisions',{}).get(f'{sha}-{number}',{}).get('scope','unknown'),ocr_revision=value['binding'].get('revision'),items=items,parser=parser)
    except (OSError,ValueError,TypeError,KeyError,sqlite3.Error,zlib.error):return dict(base,status='UNAVAILABLE')


def get(workspace,block,revision,q):
    reading = _reading(workspace,block,revision,q)
    if 'page' in reading and q.get('evidence') == 'all' and q.get('reconstruction_id') == 'saved':
        from api.inspector_evidence import display
        reading['evidence'] = display(workspace, reading, _db)
    return reading
