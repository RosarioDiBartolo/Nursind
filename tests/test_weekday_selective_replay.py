from contextlib import closing
import gzip
import json
import sqlite3
import time

import pytest

from core.pipeline.fingerprints import file_digest
from core.workspace import global_parser_replay as replay
from core.workspace.weekday_replay_compare import literal_delta
from core.workspace.weekday_selective_replay import run
from test_weekday_only_grid import monthly_document, append_cell


def fixture(tmp_path, *, reviewed=False):
    workspace=tmp_path/'ws.sqlite'; journal=tmp_path/'source.sqlite'; census=tmp_path/'census.csv'
    archive=tmp_path/'medium';archive.mkdir();output=tmp_path/'diagnostics'/'replay'
    doc=monthly_document();append_cell(doc,5,'2',275)
    doc['extraction']={'source_sha256':'a'*64}
    source=tmp_path/'source.json';source.write_text(json.dumps(doc));key=str(source);ref=key+'#p1';lot='Blocco 1/test/artifacts'
    census.write_text('frozen census')
    with gzip.open(archive/'manifest.jsonl.gz','wt') as f:f.write('')
    identity={'revision':1,'census':file_digest(census)}
    with sqlite3.connect(journal) as db:
        db.executescript('create table meta(key,value);create table pages(lot,ref);create table source_scope(lot,ref,sha,page,kind,status,reason);')
        db.executemany('insert into meta values(?,?)',[('identity',json.dumps(identity)),('source_scope_audit',json.dumps({'identity':identity}))])
        for n,kind,status in [(1,'scan','ELIGIBLE_SOURCE_CENSUS'),(2,'no_text_no_image','HOLD')]:
            db.execute('insert into pages values(?,?)',(lot,key+f'#p{n}'))
            db.execute('insert into source_scope values(?,?,?,?,?,?,?)',(lot,key+f'#p{n}','a'*64,n,kind,status,''))
    with sqlite3.connect(workspace) as db:
        db.executescript('''create table metadata(key,value);insert into metadata values('revision',7);
          create table documents(lot,id,payload);create table pages(lot,ref,doc,number);
          create table sources(id,lot,ref,kind,payload);create table detached_sources(id,lot,reason,payload);
          create table canonical_review_history(lot,ref,status,digest,page,reasons);
          create table explorer_projection(lot,ref,stage,payload);create table detail_projection(lot,ref,payload);''')
        db.execute('insert into documents values(?,?,?)',(lot,key,json.dumps({'source_digest':'a'*64})))
        db.execute('insert into pages values(?,?,?,?)',(lot,ref,key,1))
        db.execute('insert into canonical_review_history values(?,?,?,?,?,?)',(lot,ref,'SCOPED_INVENTORY_NONINTERSECTION_ONLY','a'*64,1,'[]'))
        db.execute('insert into explorer_projection values(?,?,?,?)',(lot,ref,'effective',json.dumps(dict(ref=ref,source_sha256='a'*64,page=1))))
        db.execute('insert into detail_projection values(?,?,?)',(lot,ref,replay.packed({'page':{'entities':[]}})))
        if reviewed:db.execute('insert into sources values(?,?,?,?,?)',('old',lot,ref,'ai','{}'))
    return workspace,journal,census,archive,output


@pytest.mark.parametrize('reviewed',[False,True])
def test_frozen_scope_replay_resume_and_protection_without_live_write(tmp_path,reviewed):
    args=fixture(tmp_path,reviewed=reviewed);before=file_digest(args[0]);result=run(*args)
    assert result['status']=='COMPLETE' and result['counts']['candidate_pages']==1
    assert result['counts']['held_source_pages']==1 and result['counts']['rule_added']==4
    candidate,=result['candidates'];assert bool(candidate['holds'])==reviewed
    assert not candidate['operational_admission'] and file_digest(args[0])==before
    second=run(*args)
    assert second['counts']['reused_documents']==1 and second['candidates']==result['candidates']
    with closing(replay.ro(args[0])) as db:assert replay.revision(db)==7
    # Tampered artifacts cannot be silently attributed to the old cache.
    from pathlib import Path
    Path(candidate['report']).write_text('{}')
    third=run(*args)
    assert third['counts']['processed_documents']==1 and file_digest(args[0])==before


def test_stalled_work_progress_partial_failure_and_revision_change(tmp_path,monkeypatch,caplog):
    from core.workspace import weekday_selective_replay as service
    from core.pipeline.progress import progress_operation
    args=fixture(tmp_path);real=service.compare
    def slow(*a):time.sleep(.07);return real(*a)
    monkeypatch.setattr(service,'compare',slow)
    monkeypatch.setattr(service,'progress_operation',lambda *a,**kw:progress_operation(*a,interval=.02,**kw))
    with caplog.at_level('INFO'):result=run(*args)
    assert result['status']=='COMPLETE'
    assert any('0/1 (0%)' in r.message and 'trascorso' in r.message for r in caplog.records)
    assert any('stato=success' in r.message and 'report=' in r.message for r in caplog.records)
    with sqlite3.connect(args[0]) as db:db.execute("update metadata set value=8")
    with pytest.raises(ValueError,match='identity_changed'):run(*args)
    # A missing original input produces a partial report, never a complete scan.
    (tmp_path/'source.json').unlink()
    result=run(*args[:4],tmp_path/'diagnostics'/'partial')
    assert result['status']=='PARTIAL' and result['counts']['failed_documents']==1


def test_date_direction_delta_preserves_multiplicity():
    a=('2023-10-02 08:00:00','E');b=('2023-10-03 08:00:00','U')
    result=literal_delta([a,a],[a,b])
    assert result['added']==[b] and result['removed']==[a]
    assert result['possible_date_direction_changes']==[{'before':a,'after':b}]


@pytest.mark.parametrize('variant',['detached','archived','alias','source_changed','native'])
def test_uncertain_history_aliases_and_native_scope_fail_closed(tmp_path,variant):
    args=fixture(tmp_path)
    with sqlite3.connect(args[0]) as db:
        lot,ref,doc=db.execute('select lot,ref,doc from pages').fetchone()
        if variant=='detached':
            db.execute('insert into detached_sources values(?,?,?,?)',('detached',lot,'unbound',json.dumps({'kind':'ai'})))
        if variant=='archived':db.execute("update canonical_review_history set status='REVIEWED'")
        if variant=='source_changed':db.execute('update documents set payload=?',(json.dumps({'source_digest':'b'*64}),))
        if variant=='alias':
            alias='Blocco 1/alias/artifacts'
            db.execute('insert into documents values(?,?,?)',(alias,doc,json.dumps({'source_digest':'a'*64})))
            db.execute('insert into pages values(?,?,?,?)',(alias,ref,doc,1))
            db.execute('insert into explorer_projection values(?,?,?,?)',(alias,ref,'effective',json.dumps(dict(ref=ref,source_sha256='a'*64,page=1))))
            db.execute('insert into sources values(?,?,?,?,?)',('alias_review',alias,ref,'review','{}'))
    if variant=='native':
        with sqlite3.connect(args[1]) as db:db.execute("update source_scope set kind='native',status='UNCHANGED' where page=1")
    before=file_digest(args[0]);result=run(*args)
    assert file_digest(args[0])==before
    if variant=='source_changed':assert result['status']=='PARTIAL' and not result['candidates']
    elif variant=='native':assert not result['candidates'] and result['counts']['held_source_pages']==2
    else:assert result['candidates'][0]['holds'] and not result['candidates'][0]['operational_admission']


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_cli_short_normal_verbose_json_and_failure(monkeypatch,capsys,tmp_path,mode):
    monkeypatch.syspath_prepend('src/scripts')
    import replay_weekday_calendars as cli
    result=dict(status='COMPLETE',counts=dict(selected_pages=2,candidate_pages=1,protected_or_held_readings=0),candidates=['private detail'])
    monkeypatch.setattr(cli,'run',lambda *a,**kw:result)
    args=[x for name in ('workspace','journal','census','archive','output') for x in ('--'+name,str(tmp_path/name))]+mode
    assert cli.main(args)==0
    output=capsys.readouterr().out
    assert json.loads(output)==result if '--json' in mode else 'private detail' not in output
    result['status']='PARTIAL'
    assert cli.main(args)==2
    capsys.readouterr()
    def fail(*a,**kw):raise ValueError('failed')
    monkeypatch.setattr(cli,'run',fail)
    assert cli.main(args)==1 and 'FAILED' in capsys.readouterr().out
