import json
import sqlite3
from core.workspace import analysis_incremental_high as h
from core.workspace.geometry_recovery import seal,write
from core.pipeline.fingerprints import fingerprint


def test_archived_boundary_not_current_inventory(tmp_path):
    db=sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE iterations(job_id,lot,ref,iteration); CREATE TABLE evidence(job_id,lot,ref,iteration,kind);')
    db.executemany('INSERT INTO iterations VALUES(?,?,?,?)',[('j','l','a',1),('j','l','b',1),('j','l','a',2),('j','l','new',1)])
    db.executemany('INSERT INTO evidence VALUES(?,?,?,?,?)',[('j','l','a',1,'candidates'),('j','l','new',1,'candidates')])
    report=seal(dict(job_id='j',snapshot_completed_pages=2,examined_pages=2,counts={'CANDIDATE_RECORDS':1}))
    path=tmp_path/'old.json';write(path,report)
    b=h.archive_boundary(db,'j',path)
    assert b['boundary']==2 and b['previous_candidate_records']==1


def test_lexical_no_axis_or_full_trace_read():
    db=sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE evidence(job_id,lot,ref,iteration,kind,evidence_id,payload_json);')
    weak={'bbox':[.1,.1,.2,.2],'word_indices':[1],'line_id':'l','text':'hello','ocr_confidence':10,'kind':'OCR_TOKEN_RECOVERY'}
    strong={**weak,'word_indices':[2],'text':'E19:55'}
    db.executemany('INSERT INTO evidence VALUES(?,?,?,?,?,?,?)',
                   [('j','l','r',1,'candidates',fingerprint(['candidates',c]),json.dumps(c)) for c in (weak,strong)])
    db.execute("INSERT INTO evidence VALUES('j','l','r',1,'searches','unused','invalid json ignored')")
    n,rows=h.lexical_candidates(db,{'lot':'l','ref':'r'},'j')
    assert n==2 and len(rows)==1 and rows[0][1]['text']=='E19:55'


def test_explicit_direction_and_bound_lane():
    assert h.observed_direction({'text':'Uo7:10'}, {})==('U','07:10')
    assert h.observed_direction({'text':'07:10','lane_id':'x','line_id':'l'}, {})==(None,'07:10')
    lane={'direction':'E','support':'header_plus_peer','peer_lines':['a','b','c']}
    assert h.observed_direction({'text':'07:10','lane_id':'x','line_id':'l'}, {'x':lane})==('E','07:10')


def test_large_duplicate_row_not_bound():
    rows,lanes=h.row_context({'rows':[{'line_id':'x','date':'a'},{'line_id':'x','date':'b'},{'line_id':'y','date':'c'}]})
    assert 'x' not in rows and rows['y']['date']=='c'
