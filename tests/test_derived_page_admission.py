from copy import deepcopy
from pathlib import Path

import pymupdf
import pytest
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.direct_parse import parse_one
from core.events.extraction.versioning import new_run, parser_config, current_parser
from core.workspace import derived_page_admission as v3
from core.workspace import scoped_parser
from core.workspace.page_reprocess import candidate_document
from core.workspace.projection import POLICY, build_document, identities
from core.workspace.semantic_geometry import frozen_page_layout, thumbnail_payload, view_layout
from core.workspace.store import Workspace, dump
from test_page_reprocess import fixture, make_layout


def prepared(tmp_path, monkeypatch, *, existing=False, target_manual=False, both_eventless=False):
    root,path,pdf,payload,row,_,_=fixture(tmp_path)
    with pymupdf.open() as p:
        for number in [1,2]:
            page=p.new_page(width=595,height=842)
            page.insert_text((30,50),'Giugno 2024',fontsize=20)
            page.insert_text((30,95),'17 Lu     E08:12    U15:12',fontsize=20)
        p.save(pdf)
    digest=file_digest(pdf);payload['extraction']['source_sha256']=digest
    # Old OCR has dates but omitted the punches on target page 2.
    old_layout=make_layout(2)
    if not existing:
        old_layout['words']=old_layout['words'][:4]
        old_layout['lines'][1]['text']='17 Lu';old_layout['lines'][1]['word_indices']=[2,3]
    payload['layout']['pages'][1]=old_layout
    if both_eventless:
        sibling=make_layout(1);sibling['words']=sibling['words'][:4];sibling['lines'][1]['text']='17 Lu';sibling['lines'][1]['word_indices']=[2,3]
        payload['layout']['pages'][0]=sibling
    v3.write_json(str(path),payload);raw=file_digest(path)
    first=new_run(parser_config(5));first['status']='complete'
    old_doc,_=parse_one(root,row,first,0)
    assert bool(v3._events(old_doc['pages'][1]))==existing
    ref=old_doc['pages'][1]['page_ref'];other=old_doc['pages'][0]['page_ref'];key=old_doc['document_id'];lot='lot'
    ws=Workspace(tmp_path/'mini.sqlite');ws.initialize()
    old=dict(storage='sqlite',stage='parsed',generation='base',parser_revision='prior-revision',extract_inventory='inventory',
             parser=first,document_hashes={key:fingerprint(old_doc)})
    with ws.transaction(write=True) as db:
        db.execute('INSERT INTO lots VALUES(?,?,?,?)',(lot,dump(old),str(root),POLICY))
        ws._insert_baseline(db,lot,[old_doc])
        ws._write_projection(db,lot,build_document(lot,old_doc,old,[]),identities(fingerprint(old_doc),[]))
        ws._record(db,'fixture',lot)
    created=ws.edit_event(lot,other,'CREATE',{'date':'2024-06-17','time':'06:13','direction':'E'},reason='PDF')
    if target_manual:
        created=ws.edit_event(lot,ref,'CREATE',{'date':'2024-06-17','time':'06:17','direction':'E'},reason='PDF')
    revision=created['revision']
    with ws.transaction() as db:
        baseline=ws._baseline(db,lot,key)[0][0];sources=ws._sources(db,lot,key);before=ws._read_page(db,lot,ref)['page']
        source_digest=v3.source_rows_digest(db,lot,key);sibling_projection=scoped_parser._page_projections(db,lot,[other]);all_ready=scoped_parser._full_ready(db,lot)
    new_payload=deepcopy(payload);new_layout=make_layout(2,'E08:12');new_payload['layout']['pages'][1]=new_layout
    run=new_run(parser_config(5));run['status']='complete'
    candidate=candidate_document(root,row,new_payload,baseline,run,2,tmp_path/'shadow-checkpoints')
    result=build_document(lot,candidate,dict(old,document_hashes={key:fingerprint(candidate)}),sources)
    effective=v3._decode_projection(v3._projection_map(result)[ref])[0]['page']
    new_page=v3._page(candidate,ref);events=v3._events(new_page)
    assert len(events)==2
    identity=dict(request=dict(lot=lot,doc='card.json',ref=ref,page=2,expected_revision=revision),source=digest,raw=raw,
                  parsed=fingerprint(baseline),sources=source_digest,overlay=fingerprint([]),parser=current_parser())
    proof=dict(schema=v3.SHADOW,identity=identity,candidate=candidate,run=run,layout=new_layout,raw_layout=new_layout,
               summary={'regional_recovery':{'unresolved':0}},effective_preview=effective)
    proposal=dict(proof,checksum=fingerprint(proof));approved={}
    for ident,event in events.items():
        attrs=event_attributes(event);anchor=event['anchor']
        approved[ident]=dict(entity_sha256=fingerprint(event),visual_receipt=fingerprint([digest,attrs,anchor]),source_sha256=digest,
                             layout_sha256=fingerprint(new_layout),anchor_sha256=fingerprint(anchor),**{k:attrs[k] for k in ('date','time','direction')})
    approval=dict(proposal_sha256=proposal['checksum'],reviewer='fixture: independently printed PDF',visual_raster_sha256=v3.visual_raster_digest(pdf,2),events=approved,
                  gaps=dict(parsed=v3._gap_delta(v3._page(baseline,ref),new_page),effective=v3._gap_delta(before,effective)))
    pointer=root/'parsed/run_manifest.json';pointer.parent.mkdir(exist_ok=True);v3.write_json(str(pointer),old)
    monkeypatch.setattr(v3,'location',lambda *a:(ws.path,lot));monkeypatch.setattr(scoped_parser,'location',lambda *a:(ws.path,lot))
    monkeypatch.setattr(v3,'inventory_token',lambda *a:'inventory');monkeypatch.setattr(v3,'require_complete',lambda *a:None)
    monkeypatch.setattr(v3,'load_approved',lambda *a:{})
    monkeypatch.setattr(v3,'resolve_document',lambda *a:dict(document=path,pdf=pdf,doc_json='docs/card.json',source_sha256=digest))
    return dict(row=row,root=root,path=path,pdf=pdf,digest=digest,raw=raw,payload=payload,ws=ws,lot=lot,ref=ref,other=other,key=key,revision=revision,
                proposal=proposal,approval=approval,pointer=pointer,old=old,sibling_projection=sibling_projection,source_digest=source_digest,all_ready=all_ready)


def test_derived_admission_preserves_raw_siblings_sources_and_renders(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);ws=f['ws'];lot=f['lot'];ref=f['ref']
    info=v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    assert info['parser']==f['old']['parser'] and info['extract_inventory']==f['old']['extract_inventory']
    assert v3.load_json(str(f['pointer']))==info
    v3.verify_derived_receipts(f['root'],info)
    assert file_digest(f['path'])==f['raw'] and file_digest(f['pdf'])==f['digest']
    with ws.transaction() as db:
        assert ws._revision(db)==f['revision']+1
        assert scoped_parser._page_projections(db,lot,[f['other']])==f['sibling_projection']
        assert v3.source_rows_digest(db,lot,f['key'])==f['source_digest']
        actual=scoped_parser._full_ready(db,lot)
        assert all(actual[k]==v for k,v in f['all_ready'].items()) and len(actual)==len(f['all_ready'])+2
        detail=ws._read_page(db,lot,ref)
    raw=f['payload'];parsed=detail['parsed'];effective=detail['page']
    assert fingerprint(frozen_page_layout(raw,parsed,effective,ref,2))==fingerprint(f['proposal']['layout'])
    shown,anchor_layout,flags=view_layout(raw,parsed,effective,ref,2,'semantic')
    assert flags['semantic_layout_verified'] and not flags['raw_layout_matches_semantic'] and shown==anchor_layout
    displayed,flags=thumbnail_payload(ws,lot,'card.json',2,raw,'semantic','ocr')
    assert flags['semantic_layout_verified'] and fingerprint(displayed['layout']['pages'][0])==fingerprint(shown)
    receipt=info['scoped_parser']['documents'][f['key']]['derived_page']
    sidecar=v3._sidecar(f['root'],receipt['sidecar_sha256']);tampered=v3.load_json(str(sidecar));tampered['approval']['reviewer']='tampered';v3.write_json(str(sidecar),tampered)
    with pytest.raises(ValueError,match='corrupt_derived_sidecar'):v3.verify_derived_receipts(f['root'],info)


@pytest.mark.parametrize('bad', ['event','gap','stale','source','sibling','raster'])
def test_derived_request_fail_closed(tmp_path,monkeypatch,bad):
    f=prepared(tmp_path,monkeypatch);proposal=deepcopy(f['proposal']);approval=deepcopy(f['approval']);ws=f['ws']
    if bad=='event': next(iter(approval['events'].values()))['time']='00:00'
    if bad=='gap': approval['gaps']['parsed']['invented']={'before':None,'after':'fake'}
    if bad=='source': f['path'].write_text('{}')
    if bad=='raster': approval['visual_raster_sha256']='a'*64
    if bad=='sibling':
        proposal['candidate']['pages'][0]['quality']['functional_state']='EXCLUDED'
        proposal['checksum']=fingerprint({k:v for k,v in proposal.items() if k!='checksum'});approval['proposal_sha256']=proposal['checksum']
    if bad=='stale': ws.edit_event(f['lot'],f['other'],'CREATE',{'date':'2024-06-17','time':'06:14','direction':'E'},reason='PDF')
    with pytest.raises(ValueError):v3.promote_derived_page(f['root'],proposal,approval)
    assert v3.load_json(str(f['pointer']))==f['old']
    assert not v3.pending_path(f['root']).exists()
    with ws.transaction() as db:assert v3.active(db,f['lot'])==f['old']


def test_derived_interrupted_pointer_recovery(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);write=v3.write_json
    def fail(path,payload):
        if Path(path)==f['pointer']:raise OSError('fixture interrupted pointer')
        write(path,payload)
    monkeypatch.setattr(v3,'write_json',fail)
    with pytest.raises(OSError):v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    assert v3.pending_path(f['root']).exists() and v3.load_json(str(f['pointer']))==f['old']
    new=scoped_parser.recover_scoped(f['root'])
    assert v3.load_json(str(f['pointer']))==new and not v3.pending_path(f['root']).exists()
    v3.verify_derived_receipts(f['root'],new)


def test_derived_transaction_failure_rolls_back_after_row_update(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch);ws=f['ws'];original=Workspace._write_projection
    def fail(self,*args,**kwargs):
        original(self,*args,**kwargs)
        raise OSError('fixture fail during transaction')
    monkeypatch.setattr(Workspace,'_write_projection',fail)
    with pytest.raises(OSError):v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    assert v3.load_json(str(f['pointer']))==f['old'] and not v3.pending_path(f['root']).exists()
    with ws.transaction() as db:
        assert ws._revision(db)==f['revision'] and v3.active(db,f['lot'])==f['old']
        assert scoped_parser._full_ready(db,f['lot'])==f['all_ready']
        assert v3.source_rows_digest(db,f['lot'],f['key'])==f['source_digest']
        assert scoped_parser._page_projections(db,f['lot'],[f['other']])==f['sibling_projection']


def test_derived_target_prior_parser_events_requires_geometry_migration(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch,existing=True)
    with pytest.raises(ValueError,match='derived_prior_parser_events_require_geometry_migration'):
        v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    assert v3.load_json(str(f['pointer']))==f['old']


def test_derived_target_manual_event_exact_unchanged(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch,target_manual=True);ws=f['ws']
    info=v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    assert v3.load_json(str(f['pointer']))==info
    with ws.transaction() as db:
        actual=scoped_parser._full_ready(db,f['lot'])
        assert all(actual[k]==v for k,v in f['all_ready'].items()) and len(actual)==len(f['all_ready'])+2
        assert v3.source_rows_digest(db,f['lot'],f['key'])==f['source_digest']

def test_second_derived_page_preserves_first_scope_and_source_history(tmp_path,monkeypatch):
    f=prepared(tmp_path,monkeypatch,both_eventless=True);ws=f['ws'];lot=f['lot'];key=f['key'];ref=f['other']
    first=v3.promote_derived_page(f['root'],f['proposal'],f['approval'])
    with ws.transaction() as db:
        rev=ws._revision(db);original=ws._baseline(db,lot,key)[0][0];before=ws._read_page(db,lot,ref)['page']
        sources=ws._sources(db,lot,key);before_ready=scoped_parser._full_ready(db,lot);prior_projection=scoped_parser._page_projections(db,lot,[f['ref']])
    payload=deepcopy(f['payload']);layout=make_layout(1,'E08:12');payload['layout']['pages'][0]=layout
    run=new_run(parser_config(5));run['status']='complete'
    candidate=candidate_document(f['root'],f['row'],payload,original,run,1,tmp_path/'second-checkpoint')
    projected=build_document(lot,candidate,dict(first,document_hashes={key:fingerprint(candidate)}),sources)
    effective=v3._decode_projection(v3._projection_map(projected)[ref])[0]['page'];new=v3._page(candidate,ref)
    identity=dict(request=dict(lot=lot,doc='card.json',ref=ref,page=1,expected_revision=rev),source=f['digest'],raw=f['raw'],parsed=fingerprint(original),sources=f['source_digest'],overlay=fingerprint([]),parser=current_parser())
    proposal=dict(schema=v3.SHADOW,identity=identity,candidate=candidate,run=run,layout=layout,raw_layout=layout,summary={'regional_recovery':{'unresolved':0}},effective_preview=effective);proposal['checksum']=fingerprint(proposal)
    additions={}
    for ident,e in v3._events(new).items():
        attrs=event_attributes(e);additions[ident]=dict(entity_sha256=fingerprint(e),visual_receipt=fingerprint([attrs,e['anchor']]),source_sha256=f['digest'],layout_sha256=fingerprint(layout),anchor_sha256=fingerprint(e['anchor']),**{k:attrs[k] for k in ('date','time','direction')})
    approval=dict(proposal_sha256=proposal['checksum'],reviewer='fixture',visual_raster_sha256=v3.visual_raster_digest(f['pdf'],1),events=additions,gaps=dict(parsed=v3._gap_delta(v3._page(original,ref),new),effective=v3._gap_delta(before,effective)))
    second=v3.promote_derived_page(f['root'],proposal,approval)
    head=second['scoped_parser']['documents'][key];assert head['previous_scope']==first['scoped_parser']['documents'][key]
    assert set(scoped_parser.scoped_page_proofs(second,key))=={ref,f['ref']}
    v3.verify_derived_receipts(f['root'],second)
    with ws.transaction() as db:
        assert scoped_parser._page_projections(db,lot,[f['ref']])==prior_projection and v3.source_rows_digest(db,lot,key)==f['source_digest']
        ready=scoped_parser._full_ready(db,lot);assert len(ready)==len(before_ready)+2 and all(ready[k]==v for k,v in before_ready.items())
    # Historical sidecar must still verify, even after the second page changed.
    sidecar=v3._sidecar(f['root'],head['previous_scope']['derived_page']['sidecar_sha256'])
    tampered=v3.load_json(str(sidecar));tampered['approval']['reviewer']='tampered';v3.write_json(str(sidecar),tampered)
    with pytest.raises(ValueError):v3.verify_derived_receipts(f['root'],second)
