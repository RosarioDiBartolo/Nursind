"""Historical narrowing is diagnostic, exact, and fails closed as a whole lot."""
import json
import sqlite3

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace import attendance_detached as target
from core.workspace.page_state_storage import source_history
from test_review_history_inventory import detached_fixture, db_fixture, LOT, DOC, REF, OLD


def fixture(tmp_path, monkeypatch):
    monkeypatch.setattr(target, 'LOT', LOT)
    row, historical = detached_fixture(tmp_path)
    path = db_fixture(tmp_path, detached=[row])
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript('''CREATE TABLE documents(lot TEXT,id TEXT,payload TEXT);
        CREATE TABLE pages(lot TEXT,doc TEXT,ref TEXT,number INTEGER);
        CREATE TABLE canonical_review_history(lot TEXT,ref TEXT,status TEXT,digest TEXT,page INT,reasons TEXT);''')
    db.execute('insert into documents values (?,?,?)',(LOT,DOC,json.dumps({'source_digest':OLD})))
    for ref, n in ((REF,1),(DOC+'#p2',2),('alias#p1',1)):
        db.execute('insert into pages values (?,?,?,?)',(LOT,DOC,ref,n))
    identity,proof=target.historical_binding(tmp_path,row)
    ledger=dict(schema='nursind.review_detached_binding_diagnostic.v1',publication='PROPOSAL_ONLY',
        rows=[dict(lot=LOT,source_id=row['id'],source_ref=REF,generation=row['generation'],
                   status='VERIFIED_CURRENT_MATCH',identity=identity,proof=proof)])
    audit=tmp_path/'audit.json'
    save(audit,ledger)
    return db,audit,ledger,historical


def save(path,ledger):
    ledger['digest']=fingerprint({k:v for k,v in ledger.items() if k!='digest'})
    path.write_text(json.dumps(ledger))


def test_only_diagnostic_history_narrows_and_physical_aliases_stay_protected(tmp_path,monkeypatch):
    db,audit,_,_=fixture(tmp_path,monkeypatch)
    before=list(db.iterdump())
    assert source_history(db,LOT).get(None)
    history,digest=target.diagnostic_history(db,tmp_path,LOT,audit)
    assert None not in history and REF in history and 'alias#p1' in history
    assert DOC+'#p2' not in history and digest
    assert source_history(db,LOT).get(None)
    assert list(db.iterdump())==before


@pytest.mark.parametrize('change',['seal','extra','missing','hold','generation','current','historical','other_lot'])
def test_any_unresolved_or_changed_binding_blocks_the_whole_lot(tmp_path,monkeypatch,change):
    db,audit,ledger,historical=fixture(tmp_path,monkeypatch)
    lot=LOT
    if change=='seal':
        ledger['digest']='bad';audit.write_text(json.dumps(ledger))
    elif change=='extra':
        db.execute("insert into detached_sources select 'new',lot,generation,reason,payload from detached_sources")
    elif change=='missing':
        ledger['rows']=[];save(audit,ledger)
    elif change=='hold':
        ledger['rows'][0]['status']='HOLD';save(audit,ledger)
    elif change=='generation':
        db.execute("update detached_sources set generation=?",('d'*64,))
    elif change=='current':
        db.execute('update documents set payload=?',(json.dumps({'source_digest':'b'*64}),))
    elif change=='historical':
        historical.write_text('{}')
    else:
        lot='another'
    with pytest.raises((ValueError,OSError)):
        target.diagnostic_history(db,tmp_path,lot,audit)


def test_mixed_document_keeps_inactive_review_and_active_sources(tmp_path,monkeypatch):
    db,audit,_,_=fixture(tmp_path,monkeypatch)
    db.execute('insert into sources values (?,?,?,?,?,?,?)',('review',LOT,DOC+'#p2','review','manual','{}',0))
    db.execute('insert into sources values (?,?,?,?,?,?,?)',('active',LOT,DOC+'#p3','derived','parser','{}',1))
    history,_=target.diagnostic_history(db,tmp_path,LOT,audit)
    assert DOC+'#p2' in history and DOC+'#p3' in history


def test_queue_filters_mixed_refs_resumes_and_preserves_old_checkpoint(tmp_path,monkeypatch):
    from core.workspace import attendance_queue as queue
    db,audit,_,_=fixture(tmp_path,monkeypatch)
    db.commit()
    root=tmp_path/'medium'
    for n in (1,2):
        path=root/'pages'/OLD/f'{n:05d}.json.gz'
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(b'fixture')
    monkeypatch.setattr(queue,'archive_index',lambda _: (root,{(OLD,1):{},(OLD,2):{}},
        {'decisions':{f'{OLD}-{n}':{'scope':'eligible'} for n in (1,2)}}))
    calls=[]
    def build(*args,**kwargs):
        calls.append(args[3])
        return {'status':'COMPLETE'},tmp_path/'preview.json'
    monkeypatch.setattr(queue,'build_preview',build)
    legacy=tmp_path/'diagnostics'/'attendance-preview'/'queue.json'
    legacy.parent.mkdir(parents=True)
    legacy.write_text('{"old_policy":true}')
    ws=tmp_path/'workspace.sqlite'
    planned,_=queue.run_pass(ws,root,detached_audit=audit,plan_only=True)
    assert planned['selected_pages']==1 and planned['protected_pages']==2 and not calls
    report,path=queue.run_pass(ws,root,detached_audit=audit)
    assert calls==[[DOC+'#p2']] and report['processed']==1
    resumed,same=queue.run_pass(ws,root,detached_audit=audit)
    assert same==path and resumed['reused']==1 and len(calls)==1
    assert legacy.read_text()=='{"old_policy":true}'
    with pytest.raises(ValueError,match='document_keys_outside'):
        queue.run_pass(ws,root,detached_audit=audit,document_keys=['wrong'])


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_opt_in_cli_keeps_partial_status_and_no_global_index(tmp_path,monkeypatch,capsys,mode):
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance as cli
    def run(*a,**kwargs):
        assert kwargs['detached_audit']==tmp_path/'audit.json'
        assert kwargs['document_keys']==['key'] and kwargs['plan_only']
        return dict(status='PARTIAL',processed=0,reused=0,held=0,pending=1),tmp_path/'plan.json'
    monkeypatch.setattr(cli,'run_pass',run)
    monkeypatch.setattr(cli,'index_existing',lambda *a,**k:pytest.fail('global index not allowed'))
    result=cli.main(['--workspace','ws','--discover-medium','--medium-archive','medium',
        '--detached-audit',str(tmp_path/'audit.json'),'--plan-only','--document-key','key',*mode])
    assert result==2
    stdout=capsys.readouterr().out
    assert ('report_path' in json.loads(stdout)) if '--json' in mode else stdout.startswith('PARTIAL:')
