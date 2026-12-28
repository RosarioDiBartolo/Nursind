import sqlite3

from api.attendance_navigation import with_page_links


def test_navigation_binds_ids_to_existing_pages_and_exact_lot():
    with sqlite3.connect(':memory:') as db:
        db.executescript('create table pages(lot,ref,doc,number);create table ready_projection(lot,entity_id,ref);')
        db.executemany('insert into pages values(?,?,?,?)',[
            ('lot','p1','docs/card.json',1),('lot','p2','docs/card.json',2),('foreign','p3','docs/other.json',3)])
        db.executemany('insert into ready_projection values(?,?,?)',[
            ('lot','entry','p1'),('lot','exit','p2'),('foreign','foreign-event','p3')])
        original=dict(pairing=[dict(refs=['p1','p2'],pairs=[dict(entry_ids=['entry'],exit_ids=['exit'])],
                                   events=[dict(ids=['entry']),dict(ids=['exit']),dict(ids=['new']),dict(ids=['foreign-event'])])])
        result=with_page_links(db,'lot',original,{'new':'p2','foreign-event':'p3'})['pairing'][0]
        assert result['pairs'][0]['entry_pages']==[dict(lot='lot',ref='p1',doc='card.json',page=1)]
        assert result['pairs'][0]['exit_pages'][0]['page']==2
        assert result['events'][2]['page_links'][0]['ref']=='p2'
        assert result['events'][3]['page_links']==[]
        assert 'page_links' not in original['pairing'][0]['events'][0]
