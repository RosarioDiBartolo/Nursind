"""D12 changed-Extract admission v1: eventless Parsed target, explicit visual proof.

The raw Extract artifact and receipt remain immutable. A separate content-addressed
sidecar binds the new frozen layout and exact approved proposal to a scoped SQLite
publication. No broad Parse, unverified geometry migration, or implicit approval.
"""
from copy import deepcopy
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
import re

from core.documents.checkpoint_runtime import resolve_document
from core.documents.ocr_recovery_reader import source_box
from core.semantic.anchors import Anchors
from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.events.extraction.versioning import current_parser
from core.integration.revision_values import event_attributes
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import file_digest, fingerprint
from core.semantic.models import validate_document
from core.semantic.source import pending_path
from core.workspace.parsed import active, inventory_token
from core.workspace.projection import build_document, identities, proof_document
from core.workspace.protected_scoped_parser import (_decode_projection, _event_transition, _projection_map,
    _protect_manual_gap_dispositions, _replace_in_place, source_rows_digest)
from core.workspace.scoped_parser import (SCHEMA as MANIFEST_SCHEMA, _full_ready, _locks, _page_projections,
    _retain_projection_bytes, _unchanged_projection, verify_scope_manifest, append_scope, scoped_page_proofs, scope_history)
from core.workspace.semantic_geometry import frozen_page_layout, raw_page_layout
from core.workspace.store import Workspace, dump

CONTRACT='nursind.page_reprocess.promotion.v1'
SHADOW='nursind.page_reprocess.shadow.v1'


def _sha(value):
    return isinstance(value,str) and bool(re.fullmatch('[a-f0-9]{64}',value))


def _verify(condition, reason):
    if not condition:
        raise ValueError(reason)


def _page(doc, ref):
    pages=[p for p in doc['pages'] if p['page_ref']==ref]
    _verify(len(pages)==1,'derived_page_identity')
    return pages[0]


def _events(page):
    return {e['id']:e for e in page['entities'] if e['type']=='event'}


def _gap_delta(before, after):
    a={g['gap_id']:fingerprint(g) for g in before['gaps']}
    b={g['gap_id']:fingerprint(g) for g in after['gaps']}
    return {k:{'before':a.get(k),'after':b.get(k)} for k in sorted(a.keys()|b.keys()) if a.get(k)!=b.get(k)}


def _preview(proposal, approval):
    digest=proposal.get('checksum')
    _verify(proposal.get('schema')==SHADOW and _sha(digest) and fingerprint({k:v for k,v in proposal.items() if k!='checksum'})==digest, 'derived_preview_checksum')
    _verify(set(approval)=={'proposal_sha256','reviewer','visual_raster_sha256','events','gaps'} and approval['proposal_sha256']==digest
        and isinstance(approval['reviewer'],str) and approval['reviewer'].strip() and _sha(approval['visual_raster_sha256']), 'derived_explicit_approval_missing')
    _verify(isinstance(approval['events'],dict) and bool(approval['events']) and set(approval['gaps'])=={'parsed','effective'}, 'derived_approval_scope')
    return proposal['identity'],proposal['candidate'],proposal['run']


def _sealed(proposal, approval):
    _preview(proposal, approval)
    payload=dict(schema=CONTRACT,proposal=proposal,approval=approval)
    return {**payload,'checksum':fingerprint(payload)}


def visual_raster_digest(pdf,number):
    """Independent original PDF raster receipt (150 dpi, RGB, no semantic rotation)."""
    import pymupdf
    with pymupdf.open(pdf) as document:
        _verify(1<=number<=len(document),'derived_pdf_page_missing')
        pix=document[number-1].get_pixmap(dpi=150,colorspace=pymupdf.csRGB,alpha=False)
        return fingerprint([pix.width,pix.height,pix.n,sha256(pix.samples).hexdigest()])


def _sidecar(root, digest):
    _verify(_sha(digest),'invalid_derived_receipt_digest')
    return Path(root)/'parsed/derived-pages'/f'{digest}.json'


def _write_sidecar(root, seal):
    path=_sidecar(root,seal['checksum'])
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        _verify(fingerprint(load_json(str(path)))==fingerprint(seal),'derived_receipt_collision')
    else:
        write_json(str(path),seal)
    return path


def verify_manifest_receipt(key, proof):
    """Structural verification for mixed-origin manifest readers, no file access."""
    receipt=proof.get('derived_page')
    required={'ref','number','source_sha256','raw_extract_sha256','old_layout_sha256','new_layout_sha256','sidecar_sha256','proposal_sha256','approval_sha256'}
    _verify(isinstance(receipt,dict) and set(receipt)==required and type(receipt['number']) is int and receipt['number']>0
            and receipt['ref']==f"{key}#p{receipt['number']}" and proof.get('parse')==[receipt['ref']]
            and all(_sha(receipt[k]) for k in required-{'ref','number'})
            and proof.get('proof_digest')==fingerprint(receipt),'corrupt_derived_page_receipt')


def verify_derived_receipts(root, info):
    """Verify sidecars against the active manifest, including both layout hashes."""
    for key,head in info.get('scoped_parser',{}).get('documents',{}).items():
      for proof in scope_history(head):
        if proof.get('contract')=='nursind.page_reprocess.geometry_rebind.v1':
            from core.workspace.derived_geometry_rebind import verify_rebind_sidecar
            verify_manifest_receipt(key,proof);verify_rebind_sidecar(root,proof);continue
        if proof.get('contract')!=CONTRACT:
            continue
        verify_manifest_receipt(key,proof)
        receipt=proof['derived_page'];seal=load_json(str(_sidecar(root,receipt['sidecar_sha256'])))
        _verify(seal.get('schema')==CONTRACT and seal.get('checksum')==receipt['sidecar_sha256'] and fingerprint({k:v for k,v in seal.items() if k!='checksum'})==seal['checksum'],'corrupt_derived_sidecar')
        proposal,approval=seal['proposal'],seal['approval']
        identity,candidate,_=_preview(proposal,approval)
        _verify(proposal['checksum']==receipt['proposal_sha256'] and fingerprint(approval)==receipt['approval_sha256']
            and identity['source']==receipt['source_sha256'] and identity['raw']==receipt['raw_extract_sha256']
            and fingerprint(candidate)==proof['digest'] and fingerprint(proposal['layout'])==receipt['new_layout_sha256'], 'derived_sidecar_manifest_mismatch')


def _manifest(old, candidate, identity, run, seal, original, ref, number):
    key=candidate['document_id'];scope=deepcopy(old.get('scoped_parser',{'schema':MANIFEST_SCHEMA,'documents':{},'base_generation':old['generation']}))
    _verify(ref not in scoped_page_proofs(old,key),'derived_existing_page_scope_requires_migration')
    proposal,approval=seal['proposal'],seal['approval']
    receipt=dict(ref=ref,number=number,source_sha256=identity['source'],raw_extract_sha256=identity['raw'],
        old_layout_sha256=_page(original,ref)['geometry']['layout_revision'],new_layout_sha256=fingerprint(proposal['layout']),
        sidecar_sha256=seal['checksum'],proposal_sha256=proposal['checksum'],approval_sha256=fingerprint(approval))
    append_scope(scope,key,dict(previous_generation=old['generation'],previous_digest=fingerprint(original),digest=fingerprint(candidate),
        input_fingerprint=fingerprint([identity,receipt]),run=run,patch='derived-page-reprocess-v1',parse=[ref],
        reuse=[p['page_ref'] for p in original['pages'] if p['page_ref']!=ref],contract=CONTRACT,derived_page=receipt,proof_digest=fingerprint(receipt)))
    scope.update(predecessor_generation=old['generation'],predecessor_parser_revision=old['parser_revision'])
    hashes=dict(old['document_hashes'],**{key:fingerprint(candidate)})
    info=dict(old,document_hashes=hashes,scoped_parser=scope)
    info['parser_revision']=fingerprint([old['parser_revision'],scope])
    info['generation']=fingerprint([MANIFEST_SCHEMA,old['generation'],info['parser_revision'],hashes])
    verify_scope_manifest(info)
    return info


def _validate(ws,db,lot,old,root,seal,source,recovery):
    proposal,approval=seal['proposal'],seal['approval']
    identity,candidate,run=_preview(proposal,approval);request=identity['request'];ref=request['ref'];number=request['page'];key=candidate['document_id']
    _verify(request['lot']==lot and request['expected_revision']==ws._revision(db),'derived_stale_revision')
    _verify(ws._doc(db,lot,ref)==key and old['storage']=='sqlite','derived_target_identity')
    _verify(run['parser_fingerprint']==fingerprint([current_parser(),run['config']]) and identity['parser']==current_parser(),'derived_parser_changed')
    verify_scope_manifest(old);verify_derived_receipts(root,old)
    _verify(ref not in scoped_page_proofs(old,key),'derived_existing_page_scope_requires_migration')
    original=ws._baseline(db,lot,key,parsed=old)[0][0]
    _verify(fingerprint(original)==identity['parsed']==old['document_hashes'][key], 'derived_old_document_changed')
    _verify(source_rows_digest(db,lot,key)==identity['sources'],'derived_source_rows_changed')
    _verify(file_digest(source['pdf'])==identity['source']==source['source_sha256']==original['source_digest']==candidate['source_digest'], 'derived_pdf_changed')
    _verify(visual_raster_digest(source['pdf'],number)==approval['visual_raster_sha256'],'derived_visual_raster_changed')
    _verify(file_digest(source['document'])==identity['raw'] and Path(source['doc_json']).name==request['doc'],'derived_raw_extract_changed')
    raw=load_json(str(source['document']));file_id=raw['source']['file_id'];entries=recovery.get(file_id,[])
    _verify(raw['extraction']['source_sha256']==identity['source'] and fingerprint(entries)==identity['overlay'],'derived_overlay_changed')
    _verify(not any(int(e['identity']['page_no'])==number for e in entries),'derived_target_overlay_requires_migration')
    validate_document(candidate)
    _verify(fingerprint({k:v for k,v in original.items() if k!='pages'})==fingerprint({k:v for k,v in candidate.items() if k!='pages'}),'derived_document_metadata_changed')
    _verify([p['page_ref'] for p in original['pages']]==[p['page_ref'] for p in candidate['pages']],'derived_page_set_changed')
    for old_page,new_page in zip(original['pages'],candidate['pages']):
        if old_page['page_ref']!=ref:
            _verify(fingerprint(old_page)==fingerprint(new_page),'derived_sibling_changed')
    before,after=_page(original,ref),_page(candidate,ref)
    _verify(not _events(before),'derived_prior_parser_events_require_geometry_migration')
    # The current release accepts only exact old frozen-to-raw source. Old
    # overlay/foreign geometry must be migrated explicitly, never guessed.
    raw_layout=raw_page_layout(raw,number)
    _verify(raw_layout is not None and before['geometry']['layout_revision']==fingerprint(raw_layout) and frozen_page_layout(raw,before,before,ref,number)==raw_layout,'derived_prior_layout_unverified')
    new_layout=proposal['layout'];new_hash=fingerprint(new_layout)
    _verify(fingerprint(proposal['raw_layout'])==new_hash,'derived_unapproved_layout_overlay')
    _verify(new_hash!=before['geometry']['layout_revision'] and after['geometry']['layout_revision']==new_hash,'derived_layout_not_changed_or_unbound')
    _verify(frozen_page_layout(raw,after,after,ref,number)==new_layout,'derived_new_layout_unverified')
    _verify(before['page_record'].get('source_file_id')==file_id and after['page_record'].get('source_file_id')==file_id and int(after['page_record']['page_no'])==number,'derived_new_source_identity')
    _verify(after['page_record'].get('parser_run',{}).get('run_id')==run['run_id'],'derived_run_identity')
    _verify(not proposal.get('summary',{}).get('regional_recovery',{}).get('unresolved',0),'derived_unresolved_roi')
    additions=_events(after);approved=approval['events']
    _verify(set(additions)==set(approved),'derived_approved_event_set')
    anchors=Anchors(new_layout)
    for ident,event in additions.items():
        item=approved[ident];anchor=event['anchor'];attrs=event_attributes(event);prov=event['provenance']
        _verify(all(prov.get(k)==run[v] for k,v in (('parser_version','parser_version'),('parser_run_id','run_id'),('code_fingerprint','code_fingerprint'))),'derived_event_run_identity')
        _verify(fingerprint(asdict(anchors.locate(event['value'],event=True)))==fingerprint(anchor),'derived_event_anchor_not_from_layout')
        import pymupdf
        with pymupdf.open(source['pdf']) as pdf:
            for x0,y0,x1,y1 in anchor['boxes']:
                source_box(new_layout,pdf[number-1],(x0*new_layout['width'],y0*new_layout['height'],x1*new_layout['width'],y1*new_layout['height']))
        _verify(set(item)=={'entity_sha256','visual_receipt','source_sha256','layout_sha256','anchor_sha256','date','time','direction'}
            and _sha(item['visual_receipt']) and item['entity_sha256']==fingerprint(event) and item['source_sha256']==identity['source']
            and item['layout_sha256']==new_hash==anchor['layout_revision'] and item['anchor_sha256']==fingerprint(anchor)
            and bool(anchor.get('word_indices')) and bool(anchor.get('boxes')) and item['date']==attrs['date']
            and item['time']==attrs['time'] and item['direction']==attrs['direction'],'derived_visual_event_approval_mismatch')
    _event_transition(before,after,approved,{},run)
    _verify(_gap_delta(before,after)==approval['gaps']['parsed'],'derived_parsed_gap_disposition')
    _protect_manual_gap_dispositions(before,after)
    return original,candidate,ref,number,run,identity


def _apply(ws,db,lot,old,root,seal,source,recovery):
    original,candidate,ref,number,run,identity=_validate(ws,db,lot,old,root,seal,source,recovery)
    key=candidate['document_id'];approval=seal['approval'];before_all=_full_ready(db,lot);sources_digest=source_rows_digest(db,lot)
    raw=_page_projections(db,lot,[p['page_ref'] for p in original['pages']]);old_detail,_=_decode_projection(raw[ref])
    info=_manifest(old,candidate,identity,run,seal,original,ref,number)
    sources=ws._sources(db,lot,key);projected=build_document(lot,candidate,dict(info,document_hashes={key:fingerprint(candidate)}),sources)
    new_raw=_projection_map(projected)
    _verify(set(raw)==set(new_raw),'derived_projection_scope')
    retained={k:v for k,v in raw.items() if k!=ref}
    for other,old_raw in retained.items():
        _verify(_unchanged_projection(old_raw,new_raw[other]),'derived_sibling_projection_changed')
    new_detail,_=_decode_projection(new_raw[ref]);old_effective=old_detail['page'];new_effective=new_detail['page']
    _event_transition(old_effective,new_effective,approval['events'],{},run)
    for ident,item in approval['events'].items():
        event=_events(new_effective)[ident];attrs=event_attributes(event)
        _verify(all(attrs[k]==item[k] for k in ('date','time','direction')) and fingerprint(event['anchor'])==item['anchor_sha256'],'derived_effective_event_approval_mismatch')
    _protect_manual_gap_dispositions(old_effective,new_effective)
    _verify(_gap_delta(old_effective,new_effective)==approval['gaps']['effective'],'derived_effective_gap_disposition')
    _verify(fingerprint(old_detail['decisions'])==fingerprint(new_detail['decisions']) and fingerprint(old_effective.get('entity_revisions',[]))==fingerprint(new_effective.get('entity_revisions',[])),'derived_protected_source_decisions_changed')
    _verify(frozen_page_layout(load_json(str(source['document'])),_page(candidate,ref),new_effective,ref,number)==seal['proposal']['layout'],'derived_effective_geometry_unverified')
    _replace_in_place(db,lot,candidate,{ref})
    ws._write_projection(db,lot,projected,identities(fingerprint(candidate),sources,proof_packets=proof_document(info,key)))
    _retain_projection_bytes(db,lot,retained)
    after_all=_full_ready(db,lot)
    _verify(set(after_all)==set(before_all)|{(ref,e) for e in approval['events']} and all(after_all[k]==v for k,v in before_all.items()),'derived_ready_payload_changed')
    _verify(source_rows_digest(db,lot)==sources_digest,'derived_source_rows_changed')
    _verify(fingerprint(ws._baseline(db,lot,key,parsed=info)[0][0])==fingerprint(candidate),'derived_stored_document_changed')
    db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump(info),lot))
    ws._record(db,'protected_derived_page_reprocess',lot,detail=dict(ref=ref,previous=old['generation'],generation=info['generation'],added=len(approval['events']),receipt=seal['checksum']))
    return info


def promote_derived_page(root, proposal, approval):
    """Explicit local promotion only; no HTTP apply route and never called by preview."""
    root=Path(root).resolve();path,lot=location(root);ws=Workspace(path);pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    seal=_sealed(proposal,approval);request=proposal['identity']['request'];ref=request['ref']
    with _locks(ws,lot,root):
        _verify(not pending.exists(),'derived_pending_parser_publication')
        recovery=load_approved(root,lot)
        with ws.transaction(write=True) as db:
            old=active(db,lot)
            _verify(load_json(str(pointer))==old and old['extract_inventory']==inventory_token(db,lot),'derived_baseline_pointer_changed')
            require_complete(db,lot);ws._require_projection(db,lot)
            _verify(old['parser'].get('ocr_recovery_revision')==(fingerprint(recovery) if recovery else None),'derived_overlay_generation_changed')
            previous=ws._parsed_page(db,lot,ref);source=resolve_document(root,previous['page_record']['source_file_id'])
            new=_apply(ws,db,lot,old,root,seal,source,recovery)
            _verify(load_approved(root,lot)==recovery and old['extract_inventory']==inventory_token(db,lot)
                and file_digest(source['document'])==proposal['identity']['raw'] and file_digest(source['pdf'])==proposal['identity']['source'],'derived_inputs_changed_during_promotion')
            # Write immutable audit evidence before commit. Orphan sidecar on rollback
            # is harmless: only the committed scoped manifest activates it.
            _write_sidecar(root,seal);verify_derived_receipts(root,new)
            write_json(str(pending),dict(phase='scoped',old=old,new=new))
        write_json(str(pointer),new);pending.unlink();return new
