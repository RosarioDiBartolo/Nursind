import json
from hashlib import sha256
import sqlite3
import zlib
from unittest.mock import patch

import pytest
from core.punch_coverage import visual_coverage_resume as r
from core.punch_coverage import visual_coverage_cli as o


def fixture(tmp_path):
    out=tmp_path/'diagnostics'/'visual.sqlite';out.parent.mkdir()
    src=sqlite3.connect(tmp_path/'.workspace.sqlite')
    src.executescript('create table metadata(key text primary key,value integer);insert into metadata values (\'revision\',3505);create table detail_projection(lot text,ref text,payload blob,primary key(lot,ref));')
    raws={f'p{i}':zlib.compress(json.dumps({'page':{'x':i}}).encode()) for i in range(5)}
    src.executemany('insert into detail_projection values(?,?,?)',[('Blocco 1/lot',k,v) for k,v in raws.items()]);src.commit();src.close()
    dst=sqlite3.connect(out);dst.executescript('create table meta(key text primary key,value text);create table pages(lot text,ref text,status text,detail_sha text,payload blob,elapsed_ms integer,primary key(lot,ref));')
    dst.execute('insert into meta values(?,?)',('seal',json.dumps(r._seal(3505,None))))
    dst.execute('insert into pages values(?,?,?,?,?,?)',('Blocco 1/lot','p0','DONE',sha256(raws['p0']).hexdigest(),b'preserve',0));dst.commit();dst.close()
    return out, raws


def test_indexed_resume_preserves_finished_and_parity(tmp_path):
    out,raws=fixture(tmp_path); trace=[]; existing=o._readonly
    def readonly(p):
        c=existing(p);c.set_trace_callback(trace.append);return c
    def process(lot,ref,page,store,verified):return {'status':'DONE','x':page['x'],'label':'è'}
    with patch.object(o,'_readonly',readonly),patch.object(o,'_process',process):
        a=r.run_batch(tmp_path,out,3505,limit=2);assert a['processed']==3
        b=r.run_batch(tmp_path,out,3505,limit=2);assert b['status']=='COMPLETE' and b['processed']==5
    reads=[q for q in trace if q.startswith('select payload ')];assert len(reads)==4 and all('p0' not in q for q in reads)
    with sqlite3.connect(out) as dst:
        rows=dst.execute('select ref,detail_sha,payload from pages order by ref').fetchall()
    assert rows[0][2]==b'preserve'
    for i,(ref,h,payload) in enumerate(rows[1:],1):
        assert h==sha256(raws[ref]).hexdigest()
        assert payload==zlib.compress(json.dumps({'status':'DONE','x':i,'label':'è'},ensure_ascii=False,allow_nan=False).encode(),3)


def test_revision_and_seal_mismatch_no_writes(tmp_path):
    out,_=fixture(tmp_path)
    with pytest.raises(ValueError,match='workspace_revision_changed'):r.run_batch(tmp_path,out,3506)
    with sqlite3.connect(out) as dst:dst.execute('update meta set value=? where key=\'seal\'',('{}',))
    with pytest.raises(ValueError,match='journal_identity_mismatch'):r.run_batch(tmp_path,out,3505)
    with sqlite3.connect(out) as dst:assert dst.execute('select count(*) from pages').fetchone()[0]==1


def test_hold_and_allocator_checkpoint(tmp_path):
    out,_=fixture(tmp_path)
    FzErrorSystem=type('FzErrorSystem',(RuntimeError,),{})
    def process(lot,ref,page,store,verified):
        if ref=='p1':raise ValueError('bad input')
        raise FzErrorSystem('malloc failed')
    with patch.object(o,'_process',process):
        assert r.run_batch(tmp_path,out,3505)==r.TRANSIENT_MEMORY
        assert r.run_batch(tmp_path,out,3505)==r.FRESH_MEMORY_FAILURE
    with sqlite3.connect(out) as dst:
        rows=dst.execute('select ref,status,payload from pages order by ref').fetchall()
    assert len(rows)==2 and rows[1][1]=='HOLD' and json.loads(zlib.decompress(rows[1][2]))==dict(status='HOLD',error='bad input',coverage_complete_claimed=False)


def test_scope_mismatch_even_if_counts_match(tmp_path):
    out,_=fixture(tmp_path)
    with sqlite3.connect(out) as dst:dst.execute('update pages set ref=\'not-known\'')
    with pytest.raises(ValueError,match='journal_scope_mismatch'):r.run_batch(tmp_path,out,3505)
