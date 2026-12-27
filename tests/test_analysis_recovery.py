import json
import pytest
from core.workspace import analysis_recovery as a
from core.workspace.geometry_recovery import seal
from core.pipeline.fingerprints import fingerprint


def test_strict_only_rotation_gate():
    row={'gates':{k:True for k in a.GATES},'family':'MALFORMED_CLOCK_LIKE','rotation_ccw':None}
    row['gates']['known_rotation']=False
    assert a.strict(row)
    row['gates']['known_direction']=False
    assert not a.strict(row)


def test_physical_overlap_not_tuple():
    p={'source_digest':'s','layout_revision':'l','region':{'page_no':1,'bbox':[0,0,10,10],'word_indices':[1]}}
    q={'source_digest':'s','layout_revision':'l','region':{'page_no':1,'bbox':[5,0,15,10],'word_indices':[2]}}
    assert a.collision(p,q)
    q['region']['bbox']=[11,0,20,10]
    assert not a.collision(p,q)
    q['region']['word_indices']=[1]
    assert a.collision(p,q)
    q['layout_revision']='changed'
    assert not a.collision(p,q)


def test_normalized_existing_and_new_receipt(tmp_path):
    i={'lot':'Blocco 1/test/artifacts','ref':'r','source_digest':'s','layout_revision':'l','page_sha':'p','page_no':1,'bbox':[0,0,10,10],'word_indices':[1],'predecessor':{'id':1}}
    t={'identity':i,'task_id':fingerprint(i),'geometry_gaps':[{'gap_id':'g','gap_sha256':'h'}]}
    raw=seal({'schema':'nursind.geometry_recovery.v1','task':t,'proposal':{'suggested_event':None},'status':'proposal'})
    p=tmp_path/'receipt.json';p.write_text(json.dumps(raw))
    result=a.normalized(raw,p)
    assert result['page_ref']=='r' and result['expected_gaps'][0]['gap_id']=='g'
    assert result['publication']=='none' and result['receipt_sha256']==raw['checksum']
    r={'task':{**t,'gap_id':'g','gap_sha256':'h'},'predecessor':{'id':1},'orientation':{}}
    new=seal({'schema':'nursind.orientation_recovery_pilot.v1','region':r,'result':{},'bbox_normalized':[0,0,.1,.1]})
    p.write_text(json.dumps(new))
    assert a.normalized(new,p)['region']['bbox_normalized']==[0,0,.1,.1]
    raw['task']['identity']['ref']='wrong'
    with pytest.raises(ValueError):a.normalized(raw,p)


def test_changed_scope_exact_document_or_lot():
    import sqlite3
    db=sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE changes(revision,action,lot,source_id,detail); CREATE TABLE sources(id,lot,ref); CREATE TABLE pages(lot,ref,doc);')
    db.execute('INSERT INTO pages VALUES(?,?,?)',('l','ref','doc'))
    db.execute('INSERT INTO sources VALUES(?,?,?)',('s','l','ref'))
    db.execute('INSERT INTO changes VALUES(?,?,?,?,?)',(2,'manual_evidence','l','s','{}'))
    db.execute('INSERT INTO changes VALUES(?,?,?,?,?)',(3,'unknown','other',None,'{}'))
    assert a.changed_scope(db,1,3)==({'other'},{('l','doc')})
    with pytest.raises(ValueError):a.changed_scope(db,0,3)
