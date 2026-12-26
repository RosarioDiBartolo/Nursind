from copy import deepcopy
from pathlib import Path

import pymupdf
import pytest
from core.integration.revision_values import event_attributes
from core.events.extraction.versioning import new_run, parser_config, current_parser
from core.pipeline.fingerprints import fingerprint,file_digest
from core.semantic.direct_parse import parse_one
from core.workspace import derived_geometry_rebind as r,derived_page_admission as v3,scoped_parser
from core.workspace.page_reprocess import candidate_document
from core.workspace.projection import POLICY,build_document,identities
from core.workspace.store import Workspace,dump
from test_page_reprocess import fixture,make_layout


def prepared(tmp_path,monkeypatch):
    root,path,pdf,payload,row,_,_=fixture(tmp_path)
    with pymupdf.open() as p:
        for number in [1,2]:
            page=p.new_page(width=595,height=842)
            page.insert_text((10,12),'Giugno 2024',fontsize=8)
            page.insert_text((10,28),'17 Lu     E08:00    U15:12    E16:30',fontsize=8)
        p.save(pdf)
    digest=file_digest(pdf);payload['extraction']['source_sha256']=digest;v3.write_json(str(path),payload);raw=file_digest(path)
    first=new_run(parser_config(5));first['status']='complete';doc,_=parse_one(root,row,first,0)
    ref=doc['pages'][1]['page_ref'];other=doc['pages'][0]['page_ref'];key=doc['document_id'];lot='lot'
    ws=Workspace(tmp_path/'mini.sqlite');ws.initialize();old=dict(storage='sqlite',stage='parsed',generation='base',parser_revision='prior-revision',extract_inventory='inventory',parser=first,document_hashes={key:fingerprint(doc)})
    with ws.transaction(write=True) as db:
        db.execute('INSERT INTO lots VALUES(?,?,?,?)',(lot,dump(old),str(root),POLICY));ws._insert_baseline(db,lot,[doc]);ws._write_projection(db,lot,build_document(lot,doc,old,[]),identities(fingerprint(doc),[]));revision=ws._record(db,'fixture',lot)
    with ws.transaction() as db:
        baseline=ws._baseline(db,lot,key)[0][0];before=ws._read_page(db,lot,ref)['page'];sources=v3.source_rows_digest(db,lot,key);siblings=scoped_parser._page_projections(db,lot,[other]);ready=scoped_parser._full_ready(db,lot)
    new_payload=deepcopy(payload);layout=make_layout(2)
    for w in layout['words']:w['x0']+=1;w['x1']+=1
    extra=dict(word_index=6,text='E16:30',x0=151,x1=161,y0=16,y1=28,confidence=99)
    layout['words'].append(extra);layout['lines'][1]['word_indices'].append(6);layout['lines'][1]['text']+=' E16:30';new_payload['layout']['pages'][1]=layout
    run=new_run(parser_config(5));run['status']='complete';candidate=candidate_document(root,row,new_payload,baseline,run,2,tmp_path/'shadow-checkpoints')
    candidate_page=v3._page(candidate,ref);current=build_document(lot,candidate,dict(old,document_hashes={key:fingerprint(candidate)}),[]);effective=v3._decode_projection(v3._projection_map(current)[ref])[0]['page']
    identity=dict(request=dict(lot=lot,doc='card.json',ref=ref,page=2,expected_revision=revision),source=digest,raw=raw,parsed=fingerprint(baseline),sources=sources,overlay=fingerprint([]),parser=current_parser())
    proof=dict(schema=v3.SHADOW,identity=identity,candidate=candidate,run=run,layout=layout,raw_layout=layout,summary={'regional_recovery':{'unresolved':0}},effective_preview=effective,proposals=[])
    proposal=dict(proof,checksum=fingerprint(proof));approval=dict(proposal_sha256=proposal['checksum'],reviewer='fixture: printed original physical PDF',visual_raster_sha256=v3.visual_raster_digest(pdf,2),rebind={},events={},roi={},gaps=dict(parsed=v3._gap_delta(v3._page(baseline,ref),candidate_page),effective=v3._gap_delta(before,effective)))
    prior=v3._page(baseline,ref);before_events={r.literal(e):e for e in v3._events(prior).values()};after_events={r.literal(e):e for e in v3._events(candidate_page).values()};assert len(before_events)==2 and len(after_events)==3
    with pymupdf.open(pdf) as p:
        for value,e in before_events.items():approval['rebind'][e['id']]=r.pair_receipt(e,after_events[value],prior['integration_context']['spatial_context'],layout,p[1],fingerprint([digest,value]))
    for value,e in after_events.items():
        if value in before_events:continue
        attrs=event_attributes(e);approval['events'][e['id']]=dict(entity_sha256=fingerprint(e),visual_receipt=fingerprint([digest,value]),source_sha256=digest,layout_sha256=fingerprint(layout),anchor_sha256=fingerprint(e['anchor']),**{k:attrs[k] for k in ('date','time','direction')})
    pointer=root/'parsed/run_manifest.json';pointer.parent.mkdir(exist_ok=True);v3.write_json(str(pointer),old)
    monkeypatch.setattr(r,'location',lambda *a:(ws.path,lot));monkeypatch.setattr(scoped_parser,'location',lambda *a:(ws.path,lot));monkeypatch.setattr(r,'inventory_token',lambda *a:'inventory');monkeypatch.setattr(r,'require_complete',lambda *a:None);monkeypatch.setattr(r,'load_approved',lambda *a:{});monkeypatch.setattr(r,'resolve_document',lambda *a:dict(document=path,pdf=pdf,doc_json='docs/card.json',source_sha256=digest))
    return dict(root=root,path=path,pdf=pdf,digest=digest,raw=raw,ws=ws,lot=lot,ref=ref,other=other,key=key,revision=revision,proposal=proposal,approval=approval,pointer=pointer,old=old,siblings=siblings,sources=sources,ready=ready,baseline=baseline)


def test_geometry_rebind_stable_values_and_manual_revoke(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);ws=f['ws'];lot=f['lot'];ref=f['ref']
    info=r.promote_geometry_rebind(f['root'],f['proposal'],f['approval']);v3.verify_derived_receipts(f['root'],info)
    assert file_digest(f['path'])==f['raw'] and file_digest(f['pdf'])==f['digest']
    with ws.transaction() as db:
        assert ws._revision(db)==f['revision']+1 and scoped_parser._page_projections(db,lot,[f['other']])==f['siblings']
        ready=scoped_parser._full_ready(db,lot);assert len(ready)==len(f['ready'])+1 and all(ready[k]==v for k,v in f['ready'].items())
    before=ws.page(lot,ref);ident=next(iter(f['approval']['rebind']));updated=ws.edit_event(lot,ref,'UPDATE',{'time':'08:01'},ident,'fixture',expected=before['revision']);assert any(e['id']==ident and e['value']['event_time_hhmm']=='08:01' for e in updated['page']['entities']);src=next(s for s in updated['sources'] if s['origin']=='manual');after=ws.delete_manual_sources(lot,ref,src['id'],expected=updated['revision']);assert after['page']==before['page']


@pytest.mark.parametrize('bad',['collision','duplicate','source','overlay','roi','visual'])
def test_geometry_rebind_fail_closed(tmp_path,monkeypatch,bad):
    f=prepared(tmp_path,monkeypatch);p=deepcopy(f['proposal']);a=deepcopy(f['approval']);ws=f['ws'];ids=list(a['rebind'])
    if bad=='collision':a['rebind'][ids[0]]['new_id']=a['rebind'][ids[1]]['new_id']
    if bad=='visual':a['rebind'][ids[0]]['physical_iou']=0
    if bad=='duplicate':
        page=v3._page(p['candidate'],f['ref']);e=list(v3._events(page).values());e[1]['value'].update(event_ts=e[0]['value']['event_ts'],event_kind=e[0]['value']['event_kind'],event_time_hhmm=e[0]['value']['event_time_hhmm'])
    if bad=='roi':p['summary']['regional_recovery']['unresolved']=1
    if bad=='source':
        change=ws.edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF');p['identity']['request']['expected_revision']=change['revision']
        with ws.transaction() as db:p['identity']['sources']=v3.source_rows_digest(db,f['lot'],f['key'])
    if bad=='overlay':monkeypatch.setattr(r,'load_approved',lambda *a:{'card':[{}]})
    p['checksum']=fingerprint({k:v for k,v in p.items() if k!='checksum'});a['proposal_sha256']=p['checksum']
    with pytest.raises(ValueError):r.promote_geometry_rebind(f['root'],p,a)
    assert v3.load_json(str(f['pointer']))==f['old'] and not v3.pending_path(f['root']).exists()


def test_midnight_24_not_same_as_next_day_00():
    old={'anchor':{},'value':{'event_ts':'2024-01-02 00:00:00','event_time_hhmm':'24:00','event_kind':'U'}}
    new={'anchor':{},'value':{'event_ts':'2024-01-02 00:00:00','event_time_hhmm':'00:00','event_kind':'U'}}
    assert r.literal(old)[0]=='2024-01-01' and r.literal(new)[0]=='2024-01-02'
    with pytest.raises(ValueError,match='literal'):r.pair_receipt(old,new,{}, {},None,'a'*64)


def test_geometry_rebind_transaction_and_pointer_interrupt(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);ws=f['ws'];original=Workspace._write_projection
    def fail(self,*args,**kwargs):
        original(self,*args,**kwargs);raise OSError('fixture during projection')
    monkeypatch.setattr(Workspace,'_write_projection',fail)
    with pytest.raises(OSError):r.promote_geometry_rebind(f['root'],f['proposal'],f['approval'])
    with ws.transaction() as db:assert scoped_parser._full_ready(db,f['lot'])==f['ready'] and ws._revision(db)==f['revision']
    assert v3.load_json(str(f['pointer']))==f['old'] and not v3.pending_path(f['root']).exists()
    monkeypatch.setattr(Workspace,'_write_projection',original);write=v3.write_json
    def interrupted(path,payload):
        if Path(path)==f['pointer']:raise OSError('fixture pointer')
        write(path,payload)
    monkeypatch.setattr(v3,'write_json',interrupted)
    with pytest.raises(OSError):r.promote_geometry_rebind(f['root'],f['proposal'],f['approval'])
    info=scoped_parser.recover_scoped(f['root']);assert v3.load_json(str(f['pointer']))==info and not v3.pending_path(f['root']).exists();v3.verify_derived_receipts(f['root'],info)
