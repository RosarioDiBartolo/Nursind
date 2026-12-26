from copy import deepcopy
import json
from datetime import date
import zlib

import pytest
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace import protected_scoped_parser as v2
from core.workspace.store import Workspace
from test_parser_compatibility import run


def value(when='2026-01-21 00:00:00',printed='2026-01-20',who='E',clock='24:00'):
    return dict(event_ts=when,date=printed,dow=calendar_dow(date.fromisoformat(printed)),event_kind=who,event_time_hhmm=clock,
                _semantic_order=11,event_raw='0000',daily_row_id='old-row')


def proof(old,new,anchor):
    return dict(old_ts=old['event_ts'],new_ts=new['event_ts'],direction=old['event_kind'],time=old['event_time_hhmm'],anchor_digest=fingerprint(anchor))


def test_date_only_accepts_printed_24_boundary_but_rejects_non_date_fields():
    before=value();after=value('2026-01-24 00:00:00','2026-01-23');after['daily_row_id']='new-row';p=proof(before,after,{})
    v2._date_value_transition(before,after,p)
    for key,bad in (('event_kind','U'),('_semantic_order',12),('event_raw','0001'),('date','2026-01-24'),('dow','XXX')):
        changed=dict(after,**{key:bad})
        with pytest.raises(ValueError):v2._date_value_transition(before,changed,p)


def event(ident,v,run,origin='parser'):
    return dict(id=ident,type='event',page_ref='doc#p1',parent_id=v.get('daily_row_id'),value=v,anchor={'word_indices':[1]},
                provenance=dict(origin=origin,parser_version=run['parser_version'],parser_run_id=run['run_id'],code_fingerprint=run['code_fingerprint'],base_revision=None,integration_id=None))


def test_event_identity_date_provenance_no_duplicate_and_no_unapproved_removal():
    old,new=run('a'),run('b');before=value();after=value('2026-01-24 00:00:00','2026-01-23');after['daily_row_id']='new-row';e=event('a',before,old);r=event('a',after,new);p=proof(before,after,e['anchor'])
    v2._event_transition(dict(entities=[e]),dict(entities=[r]),{}, {'a':p},new)
    manual=event('m',deepcopy(after),old,'manual_integration')
    with pytest.raises(ValueError,match='duplicates'):v2._event_transition(dict(entities=[e,manual]),dict(entities=[r,manual]),{}, {'a':p},new)
    with pytest.raises(ValueError,match='identity'):v2._event_transition(dict(entities=[e,manual]),dict(entities=[r]),{}, {'a':p},new)
    changed=deepcopy(manual);changed['value']['event_raw']='different'
    with pytest.raises(ValueError,match='previous event'):v2._event_transition(dict(entities=[e,manual]),dict(entities=[r,changed]),{}, {'a':p},new)


def test_approved_overlay_is_applied_once_from_exact_raw_pdf(tmp_path,monkeypatch):
    pdf=tmp_path/'file.pdf';pdf.write_bytes(b'PDF fixture');h=file_digest(pdf);raw=tmp_path/'doc.json';raw.write_text(json.dumps({'extraction':{'source_sha256':h}}));source={'document':raw,'pdf':pdf,'source_sha256':h};calls=[]
    def apply(payload,entries,source_doc):
        calls.append((payload,entries,source_doc));return dict(payload,ocr_recovery_overlay={'sealed':True})
    monkeypatch.setattr(v2,'apply_overlay',apply)
    assert v2._effective_input(tmp_path,{'doc_json':'docs/doc.json'},source,[{'one':1}])['ocr_recovery_overlay']
    assert len(calls)==1 and calls[0][2]=='docs/doc.json'
    raw.write_text(json.dumps({'extraction':{'source_sha256':h},'ocr_recovery_overlay':{'sealed':True}}))
    with pytest.raises(ValueError,match='unexpected prior overlay'):v2._effective_input(tmp_path,{'doc_json':'docs/doc.json'},source,[{'one':1}])
    assert len(calls)==1


def test_projection_seal_detects_exact_gap_status_and_decision_change():
    p={'gaps':[{'gap_id':'g','status':'OPEN'}]};detail={'page':p,'decisions':[{'index':1,'entity_id':'e'}],'coverage':{}};rows=[('effective',json.dumps({'ready':0}),0,1,0,0),('parsed','{}',0,1,0,0)];raw=zlib.compress(json.dumps(detail).encode()),rows
    d=v2.projection_digests(detail,[(r[0],json.loads(r[1]),*r[2:]) for r in rows],p);seal={'before_'+k:v for k,v in d.items()}
    v2._check_seal(seal,'before',raw,p)
    q=deepcopy(p);q['gaps'][0]['status']='COVERED'
    with pytest.raises(ValueError,match='gap seal changed'):v2._check_seal(seal,'before',raw,q)
    changed=deepcopy(detail);changed['decisions'][0]['entity_id']='different'
    with pytest.raises(ValueError,match='detail_digest'):v2._check_seal(seal,'before',(zlib.compress(json.dumps(changed).encode()),rows),p)


def test_in_place_preserves_source_rowid_order_retained_bytes_and_transaction_rollback(tmp_path):
    ws=Workspace(tmp_path/'mini.sqlite');ws.initialize();lot='fixture';key='doc';r1='doc#p1';r2='doc#p2'
    with ws.transaction(write=True) as db:
        db.execute('INSERT INTO lots VALUES(?,?,?,?)',(lot,'{}','path','policy'));db.execute('INSERT INTO documents VALUES(?,?,?)',(lot,key,'{}'))
        for n,ref in enumerate((r1,r2),1):db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?)',(lot,ref,key,n-1,n,'e','f','{}'))
        for i,ref in enumerate((r2,r1,r2)):
            db.execute('INSERT INTO sources VALUES(?,?,?,?,?,?,?)',(f's{i}',lot,ref,'history','manual',json.dumps({'i':i}),i%2))
    with ws.transaction() as db:
        source=v2.source_rows_digest(db,lot,key);before=tuple(db.execute('SELECT rowid,* FROM pages WHERE lot=? AND ref=?',(lot,r2)).fetchone())
    candidate=dict(document_id=key,source_digest='hash',pages=[dict(page_ref=r1,page_record={'page_no':1,'source_employee':'e','source_file_name':'f'},entities=[],gaps=[]),dict(page_ref=r2,page_record={'page_no':2,'source_employee':'e','source_file_name':'f'},entities=[],gaps=[])])
    with pytest.raises(RuntimeError):
        with ws.transaction(write=True) as db:
            v2._replace_in_place(db,lot,candidate,{r1});assert v2.source_rows_digest(db,lot,key)==source
            assert tuple(db.execute('SELECT rowid,* FROM pages WHERE lot=? AND ref=?',(lot,r2)).fetchone())==before
            raise RuntimeError('interrupted')
    with ws.transaction() as db:
        assert db.execute('SELECT payload FROM pages WHERE lot=? AND ref=?',(lot,r1)).fetchone()[0]=='{}';assert v2.source_rows_digest(db,lot,key)==source
    with ws.transaction(write=True) as db:v2._replace_in_place(db,lot,candidate,{r1})
    with ws.transaction() as db:
        assert v2.source_rows_digest(db,lot,key)==source;assert tuple(db.execute('SELECT rowid,* FROM pages WHERE lot=? AND ref=?',(lot,r2)).fetchone())==before


def test_v2_mixed_hold_only_retained_exact_old_origin(tmp_path):
    from core.semantic.parser_compatibility import plan_document
    from test_parser_compatibility import fixture
    args=fixture(tmp_path); old=args['doc']['pages'][0];old['page_record']['parser_run']=run('c')
    args['manifest']['document_hashes']['doc.json']=fingerprint(args['doc'])
    ref=old['page_ref'];args['patch']['selector']='d11_lecco_continuation_short_date_extra_o_weekday.v1'
    args['patch']['hold']=dict(generation='fixture',workspace_revision=2,expected_ready_added=0,pages={ref:dict(layout_revision=old['diagnostics']['layout_revision'],page_digest=fingerprint(old),reason='effective_identity_not_migrated')})
    assert plan_document(**args)['reason']=='hold_unverified:unknown_or_mixed_page_origin'
    decision=plan_document(**args,allow_mixed_hold=True)
    assert decision['reason']=='declared_patch' and decision['hold']==[ref]
    assert ref not in decision['parse']+decision['reuse']
    args['doc']['pages'][1]['page_record']['parser_run']=run('c');args['manifest']['document_hashes']['doc.json']=fingerprint(args['doc'])
    assert plan_document(**args,allow_mixed_hold=True)['reason']=='hold_unverified:unknown_or_mixed_page_origin'


def test_date_order_normalized_only_before_seal(monkeypatch):
    old,new=run('a'),run('b');before=value();after=value('2026-01-24 00:00:00','2026-01-23');after['_semantic_order']=99;after['daily_row_id']='new-row'
    e=event('a',before,old);r=event('a',after,new);p=proof(before,after,e['anchor']);original=dict(pages=[dict(page_ref='doc#p1',entities=[e])]);candidate=dict(pages=[dict(page_ref='doc#p1',entities=[r])]);receipts={'doc#p1':{'events':{'a':p}}}
    monkeypatch.setattr(v2,'validate_document',lambda d:d)
    normalized=v2.retain_scoped_date_order(original,candidate,receipts)
    assert normalized['pages'][0]['entities'][0]['value']['_semantic_order']==11
    assert candidate['pages'][0]['entities'][0]['value']['_semantic_order']==99
    candidate['pages'][0]['entities'][0]['value']['event_raw']='changed'
    with pytest.raises(ValueError,match='non-date'):v2.retain_scoped_date_order(original,candidate,receipts)
