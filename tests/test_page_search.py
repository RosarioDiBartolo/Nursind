import json
import sqlite3
import pytest
from core.workspace.page_search import search


def test_readonly_search(tmp_path):
    path=tmp_path/'ws.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript('''CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES('revision',7);
        CREATE TABLE lots(id,manifest); CREATE TABLE documents(lot,id,payload);
        CREATE TABLE pages(lot,ref,doc,number,payload); CREATE TABLE explorer_projection(lot,ref,stage,payload);''')
        db.execute('INSERT INTO lots VALUES(?,?)',('A',json.dumps({'parser':{'parser_fingerprint':'parser'}})))
        db.execute('INSERT INTO documents VALUES(?,?,?)',('A','doc',json.dumps({'source_digest':'digest'})))
        for ref,n in [('r1',1),('r2',2)]:
            db.execute('INSERT INTO pages VALUES(?,?,?,?,?)',('A',ref,'doc',n,json.dumps({'geometry':{'layout_revision':'layout'}})))
    result=search(path,'Block',['A'],'SELECT lot,ref AS page_ref,2 AS daily_rows FROM pages UNION ALL SELECT lot,ref,2 FROM pages')
    assert result['workspace_revision']==7
    assert len(result['groups'][0]['pages'])==2
    assert result['groups'][0]['pages'][0]['evidence']=={'daily_rows':2}
    with pytest.raises(sqlite3.DatabaseError): search(path,'Block',['A'],'DELETE FROM pages RETURNING lot,ref AS page_ref')
    with pytest.raises(ValueError): search(path,'Block',['B'],'SELECT lot,ref AS page_ref FROM pages')
    with sqlite3.connect(path) as db: assert db.execute('SELECT COUNT(*) FROM pages').fetchone()[0]==2
