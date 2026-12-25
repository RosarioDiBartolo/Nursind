import json
from datetime import date
from core.pipeline.fingerprints import fingerprint
from core.workspace.missing_row_detection import detect_missing_rows,recover_candidate,WEEKDAYS


def refresh(p):
    rev=fingerprint(p['integration_context']['spatial_context']);p['geometry']['layout_revision']=rev
    for e in p['entities']:e['anchor']['layout_revision']=rev


def page(*,missing=(4,),raw_missing=True,sparse=False):
    p={'page_ref':'p1','geometry':{'width':1000,'height':1000,'layout_revision':'layout','coordinate_space':'upright_layout_normalized_top_left'},'integration_context':{'revision':'base','period':'2024-02','page':{'source_digest':'sha','parser_id':'column_punches'},'spatial_context':{'width':1000,'height':1000,'words':[]}},'gaps':[],'entities':[]}
    words=p['integration_context']['spatial_context']['words']; entities=p['entities']
    def word(t,x,y,width=15):
        i=len(words);words.append(dict(word_index=i,text=t,bbox=[x,y-3,x+width,y+3],confidence=99));return i
    def entity(kind,key,value,parent='p1',ids=()):
        entities.append(dict(type=kind,id=key,value=value,parent_id=parent,anchor=dict(layout_revision='layout',word_indices=list(ids))))
    entity('period','period',dict(year=2024,month=2),ids=(word('FEBBRAIO',100,20,60),word('2024',165,20,30)))
    entity('table','table',dict(kind='inferred_punch_table',bbox=[160,75,600,700]))
    for i,direction in enumerate('EU'):entity('column',f'col{i}',dict(geometry='observed',direction=direction),'table')
    for d in range(1,30):
        y=100+20*d
        if sparse and d not in (1,3,5,29):continue
        if d in missing and not raw_missing:continue
        ids=(word(str(d),30,y),word(WEEKDAYS[date(2024,2,d).weekday()],55,y))
        if d in missing:
            word('E07:01',180,y,40);word('U14:00',300,y,40);continue
        entity('daily_row',f'r{d}',{})
        entity('date',f'd{d}',dict(date=f'2024-02-{d:02}'),f'r{d}',ids)
    refresh(p); return p


def test_parser_missing_and_recovery():
    p=page(); g,=detect_missing_rows(p)
    assert g['type']=='missing_daily_row' and g['reason']=='parser_missing_daily_row'
    assert g['row_evidence']['expected_date']=='2024-02-04' and g['row_evidence']['bbox_hypothesized']
    assert g['anchor']['boxes'][0]==g['row_evidence']['bbox']
    g=json.loads(json.dumps(g)); r=recover_candidate(p,g)
    assert [(e['direction'],e['time']) for e in r['events']]==[('E','07:01'),('U','14:00')]
    assert all(e['word_indices'] for e in r['events'])
    assert detect_missing_rows(p)[0]['gap_id']==g['gap_id']


def test_absent_tokens_no_ocr_claim():
    p=page(raw_missing=False); g,=detect_missing_rows(p)
    assert g['reason']=='suspected_missing_daily_row' and recover_candidate(p,g) is None


def test_sparse_partial_conflicting_and_movement_veto():
    assert not detect_missing_rows(page(sparse=True))
    assert not detect_missing_rows(page(missing=(1,)))
    p=page();p['integration_context']['page']['parser_id']='movement_list';assert not detect_missing_rows(p)
    p=page();p['integration_context']['page']['source_mismatch']=True;assert not detect_missing_rows(p)
    p=page();p['integration_context']['spatial_context']['words'][0]['text']='STAMPA';assert not detect_missing_rows(p)
    p=page();w=p['integration_context']['spatial_context']['words'][2]; w['bbox'][1]+=20; w['bbox'][3]+=20; assert not detect_missing_rows(p)


def test_ambiguous_clocks_never_recovered():
    p=page();w=next(w for w in p['integration_context']['spatial_context']['words'] if w['text']=='E07:01');w['text']='07:01';refresh(p)
    g,=detect_missing_rows(p);assert recover_candidate(p,g) is None
    w['text']='E29:10';assert recover_candidate(p,g) is None
    w['text']='E07:01';w['confidence']=50;assert recover_candidate(p,g) is None
    w['confidence']=99;g['row_evidence']['expected_date']='2024-02-05';assert recover_candidate(p,g) is None




def test_cli_default_is_read_only(tmp_path,monkeypatch,capsys):
    import sqlite3
    from contextlib import contextmanager
    from pathlib import Path
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'src/scripts'))
    import recover_missing_rows as cli
    class MockWorkspace:
        path=tmp_path/'workspace.sqlite'
        @contextmanager
        def transaction(self):
            c=sqlite3.connect(':memory:');c.execute('CREATE TABLE pages(lot,ref)');c.execute("INSERT INTO pages VALUES('lot','ref')")
            try:yield c
            finally:c.close()
        def _revision(self,db):return 42
        def scan_missing_rows(self,lot,ref,**kwargs):
            assert (lot,ref)==('lot','ref') and kwargs==dict(expected=42,recover=True,dry_run=True)
            return dict(revision=42,detected=1,added=0,recovered=0,unresolved=1,skipped=0)
    monkeypatch.setattr(cli,'select_lots',lambda *a:{'lot':tmp_path/'artifacts'})
    monkeypatch.setattr(cli,'registered_workspace',lambda *a:(MockWorkspace(),{'lot':'lot'}))
    monkeypatch.setattr(cli,'setup_logging',lambda *a:None)
    output=tmp_path/'report.json'
    assert cli.main(['--run','block','--ref','ref','--recover','--out',str(output)])==0
    assert json.loads(output.read_text())['dry_run'] is True
    assert 'dry_run=True' in capsys.readouterr().out
    assert cli.main(['--run','block','--ref','ref','--out',str(output)])==2
    checkpoint=json.loads(output.read_text());checkpoint['status']='partial'
    output.write_text(json.dumps(checkpoint))
    assert cli.main(['--run','block','--ref','ref','--recover','--resume','--out',str(output)])==0
    assert json.loads(output.read_text())['processed']==1
    assert json.loads(output.read_text())['counts']['detected']==1
