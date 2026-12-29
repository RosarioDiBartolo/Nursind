from copy import deepcopy
import json
import sqlite3

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_additions import apply_additions, sealed, SCHEMA, OPERATION
from core.workspace.documentary_addition_admission import preservation
from core.workspace.documentary_addition_proofs import check_current


def page(ref='doc#p1'):
    return dict(page_ref=ref,entities=[],gaps=[],quality={'functional_state':'READY','parser':'COMPLETE'},
        geometry={'layout_revision':'old'},integration_context={'revision':'old','page':{}},
        page_record=dict(page_no=int(ref[-1]),source_digest='a'*64,events_extracted=0))


def payload(ref='doc#p1',time='08:00'):
    event=dict(timestamp='2026-01-02 '+time+':00',direction='E',
        pdf_anchor=dict(coordinate_space='pdf_rendered_normalized_top_left',source_digest='a'*64,page=int(ref[-1]),bbox=[.1,.2,.3,.4]))
    return sealed(dict(schema=SCHEMA,operation=OPERATION,ref=ref,page=int(ref[-1]),source_digest='a'*64,events=[event]))



@pytest.mark.parametrize("failure", [None, "new", "direct", "missing", "unknown", "changed", "alias"])
def test_scoped_documentary_writer_preserves_all_history(failure):
    from core.workspace.detached_history_scope import ACTION, detached_snapshot

    db, bundle = database()
    db.executescript("create table changes(revision,action,lot,detail);"
                     "alter table detached_sources add column generation;")
    for n in range(45):
        ref = f"old#p{n+1}"
        raw = json.dumps(dict(kind="review", ref=ref, payload=dict(evidence="proof")))
        db.execute("insert into detached_sources values(?,?,?,?,?,?)",
                   (f"s{n}", "lot", ref, "page_revision_changed", raw, "g"))
        if n < 34:
            db.execute("insert into sources values(?,?,?,?,?,?,?)",
                       (f"current{n}", "lot", ref, "review", "manual", "{}", 1))
    rows = detached_snapshot(db, "lot")
    proofs = [dict(row_digest=fingerprint(r), source_id=r["id"], generation="g",
                   evidence="proof", sha="b"*64, page=i+1) for i, r in enumerate(rows)]
    targets = [[p["ref"], p["source_digest"], p["page"]] for p in bundle["pages"]]
    record = sealed(dict(lot="lot", revision=6, inventory=fingerprint(rows),
                         proofs=proofs, targets=targets))
    db.execute("insert into changes values(6,?,'lot',?)", (ACTION, json.dumps(record)))
    if failure == "new":
        db.execute("insert into detached_sources values('extra','lot','other','changed',?,'g')", (raw,))
    if failure == "missing":
        db.execute("delete from changes")
    if failure == "direct":
        db.execute("insert into sources values('new','lot','doc#p2','review','manual','{}',0)")
    if failure == "unknown":
        db.execute("update canonical_review_history set status='HOLD_UNKNOWN'")
    if failure == "changed":
        db.execute("update detached_sources set generation='different'")
    if failure == "alias":
        db.execute("insert into pages values('lot','doc','alias#p1',1)")
        item = bundle["pages"][0]
        item["aliases"].insert(0, ["lot", "alias#p1"])
        bundle["pages"][0] = sealed({k:v for k,v in item.items() if k != "digest"})
        bundle = sealed({k:v for k,v in bundle.items() if k != "digest"})
    if failure:
        with pytest.raises(ValueError):
            check_current(db, bundle)
    else:
        changes = db.total_changes
        check_current(db, bundle)
        check_current(db, bundle)
        assert db.total_changes == changes
        assert detached_snapshot(db, "lot") == rows
        assert db.execute("select count(*) from sources where active=1").fetchone()[0] == 34
    db.close()


def test_additive_provenance_pdf_anchor_and_layout_preservation():
    old=page();old['gaps']=[dict(gap_id='gap',type='missing',status='OPEN',reason='unresolved')]
    before=deepcopy(old);result=apply_additions(old,[payload()])
    assert old==before and result['geometry']==old['geometry'] and result['gaps']==old['gaps']
    assert result['quality']['functional_state']=='REVIEW_REQUIRED'
    event=result['entities'][0]
    assert event['provenance']['origin']=='documentary_verified'
    assert event['anchor']['layout_revision'] is None
    assert event['documentary_evidence']['pdf_anchor']['source_digest']=='a'*64
    assert preservation(before,result,[('2026-01-02','08:00','E')])==1


@pytest.mark.parametrize('bad',['seal','sha','page','duplicate','nan','date'])
def test_unbound_or_duplicate_additions_fail_closed(bad):
    old=page();value=payload()
    if bad=='seal':value['digest']='changed'
    else:
        value.pop('digest')
        if bad=='sha':value['events'][0]['pdf_anchor']['source_digest']='b'*64
        if bad=='page':value['events'][0]['pdf_anchor']['page']=2
        if bad=='nan':value['events'][0]['pdf_anchor']['bbox'][0]=float('nan')
        if bad=='date':value['events'][0]['timestamp']='2026-02-31 08:00:00'
        value=sealed(value)
    if bad=='duplicate':old=apply_additions(old,[payload()])
    with pytest.raises(ValueError):apply_additions(old,[value])


def database():
    import zlib
    db=sqlite3.connect(':memory:');db.row_factory=sqlite3.Row
    db.executescript('''create table metadata(key,value);insert into metadata values('revision',7);
      create table sources(id,lot,ref,kind,origin,payload,active);
      create table detached_sources(id,lot,ref,reason,payload);
      create table documents(lot,id,payload);
      create table pages(lot,doc,ref,number);
      create table explorer_projection(lot,ref,stage,payload);
      create table detail_projection(lot,ref,payload);
      create table canonical_review_history(lot,ref,status,digest,page,reasons);''')
    db.execute('insert into documents values (?,?,?)',('lot','doc',json.dumps({'source_digest':'a'*64})))
    values=[]
    for n in (1,2):
        ref=f'doc#p{n}';p=page(ref);detail={'page':p}
        value=payload(ref);value.pop('digest');value.update(baseline_detail=fingerprint(detail),aliases=[['lot',ref]])
        extra=deepcopy(value['events'][0]);extra['timestamp']='2026-01-02 09:00:00';value['events'].append(extra);values.append(sealed(value))
        db.execute('insert into pages values (?,?,?,?)',('lot','doc',ref,n))
        db.execute('insert into detail_projection values (?,?,?)',('lot',ref,zlib.compress(json.dumps(detail).encode())))
        db.execute('insert into explorer_projection values (?,?,?,?)',('lot',ref,'effective',json.dumps({'history_scope':'scoped_nonintersection'})))
        db.execute('insert into canonical_review_history values (?,?,?,?,?,?)',('lot',ref,'SCOPED_INVENTORY_NONINTERSECTION_ONLY','a'*64,n,'[]'))
    return db,sealed(dict(schema=SCHEMA,revision=7,lot='lot',pages=values))


@pytest.mark.parametrize('change',['none','revision','review','unknown','alias','source','source_digest','baseline'])
def test_current_scope_exact_history_and_alias_guard(change):
    db,bundle=database()
    if change=='revision':db.execute("update metadata set value=8")
    if change in ('review','source'):
        db.execute('insert into sources values (?,?,?,?,?,?,?)',('id','lot','doc#p1','review' if change=='review' else 'history','manual','{}',0))
    if change=='unknown':db.execute("update explorer_projection set payload='{}'")
    if change=='alias':db.execute("insert into pages values ('lot','doc','alias#p1',1)")
    if change=='source_digest':db.execute('update documents set payload=?',(json.dumps({'source_digest':'b'*64}),))
    if change=='baseline':
        import zlib
        db.execute('update detail_projection set payload=?',(zlib.compress(json.dumps({'page':{}}).encode()),))
    if change=='none':check_current(db,bundle)
    else:
        with pytest.raises(ValueError):check_current(db,bundle)
    db.close()


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_cli_default_verbose_json_and_failure(monkeypatch,capsys,tmp_path,mode):
    monkeypatch.syspath_prepend('src/scripts')
    import verified_documentary_additions as cli
    monkeypatch.setattr(cli,'dry_run',lambda a:dict(status='DRY_RUN_VERIFIED',baseline_revision=7))
    args=['--workspace','ws','--dry-run','--adjudication','a','--guard','g','--sources','s','--output',str(tmp_path),*mode]
    assert cli.main(args)==0
    output=capsys.readouterr().out
    assert (json.loads(output)['status']=='DRY_RUN_VERIFIED') if '--json' in mode else output.startswith('DRY_RUN_VERIFIED:')
    def fail(args):raise ValueError('documentary_revision_changed')
    monkeypatch.setattr(cli,'dry_run',fail)
    assert cli.main(args)==1
    assert 'FAILED' in capsys.readouterr().out


def test_compatibility_is_exact_and_unknown_policies_stay_blocked(monkeypatch):
    from core.workspace import projection as p
    from core.workspace import documentary_policy_compat as compat
    assert p.compatible_projection_policy(compat.PREVIOUS)
    assert p.compatible_projection_policy(p.LEGACY_POLICY)
    assert not p.compatible_projection_policy('unknown')
    monkeypatch.setattr(compat,'COMPOSITION','changed')
    assert not p.compatible_projection_policy(compat.PREVIOUS)


@pytest.mark.parametrize('tamper',[None,'revision','projection','source','later_revision'])
def test_scoped_backup_rollback_and_concurrent_change_guards(tmp_path,tamper):
    from core.workspace.store import Workspace
    from core.workspace.documentary_addition_storage import snapshot
    from core.workspace.documentary_addition_admission import rollback,source_rows
    ws=Workspace(tmp_path/'ws.sqlite');ws.initialize()
    with ws.transaction(write=True) as db:
        db.execute("insert into lots values ('lot','{}','unused','policy')")
        db.execute("insert into documents values ('lot','doc','{}')")
        db.execute("insert into pages values ('lot','doc#p1','doc',0,1,null,null,'{}')")
        db.execute("insert into detail_projection values ('lot','doc#p1',?)",(b'original',))
        before=snapshot(db,'lot','doc')
        db.execute("update detail_projection set payload=?",(b'added',))
        db.execute("insert into sources values ('new','lot','doc#p1','history','documentary_verified','{}',1)")
        after=snapshot(db,'lot','doc')
        db.execute("update metadata set value=1 where key='revision'")
        backup=sealed(dict(schema='nursind.documentary_addition_backup.v1',lot='lot',document='doc',revision=0,
            applied_revision=1,source_ids=['new'],prior_sources=[],after_sources=source_rows(db,'lot','doc'),before=before,after=after))
        if tamper in ('revision','later_revision'):db.execute("update metadata set value=2 where key='revision'")
        if tamper=='projection':db.execute("update detail_projection set payload=?",(b'changed',))
        if tamper=='source':db.execute("update sources set payload='changed'")
    path=tmp_path/'backup.json';path.write_text(json.dumps(backup))
    if tamper and tamper!='later_revision':
        with pytest.raises(ValueError):rollback(ws.path,path)
    else:
        assert rollback(ws.path,path,expected_revision=2 if tamper=='later_revision' else None)['status']=='ROLLED_BACK'
        with ws.transaction() as db:
            assert snapshot(db,'lot','doc')==before and not source_rows(db,'lot','doc')


def adjudication_fixture():
    return {'decisions':[dict(lot='lot',ref='doc#p1',event_id=str(i),
        anchor={'boxes':[[.1,.2,.3,.4]]},status='VISUAL_DATE_TIME_DIRECTION_CONFIRMED') for i in range(6)]
        +[dict(lot='lot',ref='doc#p1',event_id='hold',anchor={'boxes':[[.1,.2,.3,.4],[.4,.5,.6,.7]]},
               status='VISUAL_CONFIRMED_SPLIT_ANCHOR_HOLD')]}


def test_declared_document_selection_never_admits_hold():
    from core.workspace.documentary_addition_proofs import select_occurrences
    a=adjudication_fixture();key=fingerprint(['lot','doc'])
    assert len(select_occurrences(a,6,key))==6
    with pytest.raises(ValueError,match='scope_mismatch'):select_occurrences(a,7,key)
    with pytest.raises(ValueError,match='scope_mismatch'):select_occurrences(a,6,'unknown')
    a['decisions'][-1]['status']='VISUAL_DATE_TIME_DIRECTION_CONFIRMED'
    with pytest.raises(ValueError,match='anchor_ambiguous'):select_occurrences(a,7,key)


@pytest.mark.parametrize('change',['lot','document','duplicate','count'])
def test_declared_bundle_scope_is_single_and_exact(change):
    from core.workspace.documentary_addition_proofs import select_occurrences
    a=adjudication_fixture()
    if change=='lot':a['decisions'][0]['lot']='other'
    if change=='document':a['decisions'][0]['ref']='other#p1'
    if change=='duplicate':a['decisions'][0]['event_id']='1'
    with pytest.raises(ValueError):select_occurrences(a,True if change=='count' else 6,None)


@pytest.mark.parametrize('change',[None,'event','review','baseline'])
def test_duplicate_document_guard_is_checked_before_admission(change):
    import zlib
    db,bundle=database();ref='other#p1';detail={'page':page(ref)}
    if change=='event':detail['page']['entities']=[dict(type='event',anchor={},value={'event_ts':'2026-01-02 08:00:00','event_kind':'E','event_time_hhmm':'08:00'})]
    db.execute('insert into documents values (?,?,?)',('lot','other',json.dumps({'source_digest':'b'*64})))
    db.execute('insert into pages values (?,?,?,?)',('lot','other',ref,1))
    db.execute('insert into detail_projection values (?,?,?)',('lot',ref,zlib.compress(json.dumps(detail).encode())))
    db.execute('insert into explorer_projection values (?,?,?,?)',('lot',ref,'effective',json.dumps({'history_scope':'scoped_nonintersection'})))
    db.execute('insert into canonical_review_history values (?,?,?,?,?,?)',('lot',ref,'SCOPED_INVENTORY_NONINTERSECTION_ONLY','b'*64,1,'[]'))
    guard=sealed(dict(schema=SCHEMA,ref=ref,page=1,source_digest='b'*64,baseline_detail=fingerprint(detail),aliases=[['lot',ref]],events=[]))
    if change=='review':db.execute('insert into sources values (?,?,?,?,?,?,?)',('id','lot',ref,'review','manual','{}',0))
    if change=='baseline':db.execute('update detail_projection set payload=? where ref=?',(zlib.compress(b'{}'),ref))
    bundle=sealed({**{k:v for k,v in bundle.items() if k!='digest'},'duplicate_guards':[guard]})
    if change:
        with pytest.raises(ValueError):check_current(db,bundle)
    else:check_current(db,bundle)
    db.close()


@pytest.mark.parametrize('change',['count','representative','locator','source'])
def test_pdf_transcription_rejects_modified_verified_evidence(tmp_path,change):
    from core.workspace.documentary_pdf_transcription import prepare
    from core.pipeline.fingerprints import file_digest
    items=[dict(timestamp='2026-01-02 08:00:00',direction='E',pdf_anchor={'source_digest':'a'*64})]
    evidence=sealed(dict(schema='nursind.weekday_pdf_visual_verification.v1',publication='PROPOSAL_ONLY',logical_verified_events=1,
        duplicate={'independently_identical_page_render':True},sources={'records':[
            dict(ref='a#p1',source_digest='a'*64,raster_sha256='same'),dict(ref='b#p1',source_digest='b'*64,raster_sha256='same')]},
        verified_events=items,verified_pdf_locators=items))
    path=tmp_path/'verification.json';path.write_text(json.dumps(evidence))
    a=dict(verification=str(path),verification_file_digest=file_digest(path),primary_ref='a#p1',
        page_bindings=[dict(ref='a#p1'),dict(ref='b#p1')],events=[dict(items[0],candidate_event='visual:'+fingerprint(items[0]),adjudication_digest=evidence['digest'])])
    if change=='representative':a['primary_ref']='b#p1'
    if change=='locator':a['events'][0]['pdf_anchor']={'source_digest':'c'*64}
    if change=='source':a['verification_file_digest']='changed'
    with pytest.raises(ValueError):prepare(tmp_path/'unused.sqlite',a,tmp_path,2 if change=='count' else 1,None)
