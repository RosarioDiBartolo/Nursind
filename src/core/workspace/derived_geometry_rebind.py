"""Explicit source-free geometry reassociation; historical event identities survive.

New physical parser records remain the integration context; approved old event IDs,
full READY values and provenance remain canonical. Only anchor and parent are
changed by exact one-to-one value, row and original-PDF visual receipts.
"""
from collections import Counter
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path

from core.documents.checkpoint_runtime import resolve_document
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.documents.ocr_recovery_reader import source_box
from core.events.extraction.versioning import current_parser
from core.integration.catalog import page_catalog
from core.integration.revision_values import event_attributes
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import file_digest, fingerprint
from core.semantic.anchors import Anchors
from core.semantic.models import validate_document, event_pairing_status
from core.semantic.source import pending_path
from core.drive.scan.inventory import location
from core.workspace import derived_page_admission as v3
from core.workspace.parsed import active, inventory_token
from core.workspace.projection import build_document, identities, proof_document
from core.workspace.protected_scoped_parser import (_decode_projection, _projection_map, _protect_manual_gap_dispositions,
    _replace_in_place, source_rows_digest)
from core.workspace.scoped_parser import (SCHEMA as MANIFEST_SCHEMA, _full_ready, _locks, _page_projections,
    _retain_projection_bytes, _unchanged_projection, verify_scope_manifest)
from core.workspace.semantic_geometry import frozen_page_layout, raw_page_layout
from core.workspace.store import Workspace, dump

CONTRACT='nursind.page_reprocess.geometry_rebind.v1'
MIN_PHYSICAL_IOU=.35  # only a lower bound; independent exact visual confirmation is mandatory


def require(condition,reason):
    if not condition:raise ValueError(reason)


def literal(entity):
    a=event_attributes(entity)
    return a['date'], entity['value'].get('event_ts'), a['time'], a['direction']


def _parent_date(page,event):
    dates=[d['value'].get('date') for d in page['entities'] if d['type']=='date' and d['parent_id']==event['parent_id']]
    require(len(dates)==1 and dates[0]==literal(event)[0],'rebind_daily_row_date_unverified')
    require(any(r['id']==event['parent_id'] and r['type']=='daily_row' for r in page['entities']),'rebind_row_missing')
    return dates[0]


def physical_box(layout,anchor,pdf_page):
    require(bool(anchor['boxes']) and bool(anchor['word_indices']),'rebind_anchor_missing')
    boxes=[]
    for x0,y0,x1,y1 in anchor['boxes']:
        clip,_=source_box(layout,pdf_page,[x0*layout['width'],y0*layout['height'],x1*layout['width'],y1*layout['height']]);boxes.append(clip)
    result=boxes[0]
    for box in boxes[1:]:result=result|box
    return result


def overlap(a,b):
    intersection=(a&b).get_area();union=a.get_area()+b.get_area()-intersection
    return intersection/union if union else 0


def pair_receipt(old,new,old_layout,new_layout,pdf_page,visual_receipt):
    a,b=literal(old),literal(new)
    require(a==b and event_pairing_status(old)==event_pairing_status(new)=='READY','rebind_literal_mismatch')
    require(v3._sha(visual_receipt),'rebind_visual_receipt_missing')
    old_anchor,new_anchor=old['anchor'],new['anchor']
    require(fingerprint(asdict(Anchors(old_layout).locate(old['value'],event=True)))==fingerprint(old_anchor),'rebind_old_anchor_unverified')
    require(fingerprint(asdict(Anchors(new_layout).locate(new['value'],event=True)))==fingerprint(new_anchor),'rebind_new_anchor_unverified')
    iou=overlap(physical_box(old_layout,old_anchor,pdf_page),physical_box(new_layout,new_anchor,pdf_page))
    require(iou>=MIN_PHYSICAL_IOU,'rebind_physical_overlap_insufficient')
    return dict(new_id=new['id'],old_entity_sha256=fingerprint(old),new_entity_sha256=fingerprint(new),
        old_anchor_sha256=fingerprint(old_anchor),new_anchor_sha256=fingerprint(new_anchor),
        old_parent=old['parent_id'],new_parent=new['parent_id'],literal=list(a),physical_iou=round(iou,6),visual_receipt=visual_receipt)


def _recover_context(page, raw_alias):
    """Rebuild current physical catalog with stable old raw event IDs.

    This is distinct from historical canonical entity.value. Future review resolves
    old identity against new physical lines without rewriting historical provenance.
    """
    view=page['integration_context'];evidence=page['diagnostics'];physical=view['spatial_context']
    events=[]
    for row in view['protected_events']:
        item=deepcopy(row);item['event_id']=raw_alias.get(item['event_id'],item['event_id']);events.append(item)
    require(len({e['event_id'] for e in events})==len(events),'rebind_raw_identity_collision')
    if 'event_row_links' in evidence:
        links=evidence['event_row_links'];rekeyed={raw_alias.get(k,k):v for k,v in links.items()}
        require(len(rekeyed)==len(links),'rebind_row_link_collision');evidence['event_row_links']=rekeyed
    lines=[dict(line_id=l.get('line_id'),line_no=i,text=l.get('text')) for i,l in enumerate(physical.get('lines',[]),1)]
    if 'row_refs' not in view:
        # Complete pages use catalogue_records' minimal canonical context.
        require(not view['targets'],'rebind_nonminimal_targets_changed')
        page['integration_context']={**view,'protected_events':events,'revision':fingerprint([view['page'],evidence,events])}
        return
    rebuilt=page_catalog(view['page'],evidence,events,lines)
    require(set(rebuilt['targets'])==set(view['targets']),'rebind_integration_targets_changed')
    rebuilt['spatial_context']=physical;page['integration_context']=rebuilt


def normalize(original, candidate, ref, approval, pdf_page):
    old=v3._page(original,ref);fresh=v3._page(candidate,ref);old_events=v3._events(old);new_events=v3._events(fresh)
    require(bool(old_events) and bool(approval['rebind']) and set(approval['rebind'])==set(old_events),'rebind_incomplete_old_scope')
    require(not fresh['gaps'],'rebind_new_gaps_require_explicit_geometry_migration')
    require(all(event_pairing_status(e)=='READY' for e in list(old_events.values())+list(new_events.values())),'rebind_nonready_event_requires_migration')
    require(all(q==1 for q in Counter(literal(e) for e in old_events.values()).values()) and all(q==1 for q in Counter(literal(e) for e in new_events.values()).values()),'rebind_duplicate_literal_requires_migration')
    mapped={v['new_id'] for v in approval['rebind'].values()};new_only=set(new_events)-mapped
    require(len(mapped)==len(old_events) and mapped<=set(new_events) and new_only==set(approval['events']) and bool(new_only),'rebind_new_event_scope')
    require(not (new_only & set(old_events)),'rebind_new_id_collides_old')
    old_layout=old['integration_context']['spatial_context'];new_layout=fresh['integration_context']['spatial_context']
    raw_alias={};replacements={};old_rows={};new_rows={}
    for old_id,receipt in approval['rebind'].items():
        a,b=old_events[old_id],new_events[receipt['new_id']]
        expected=pair_receipt(a,b,old_layout,new_layout,pdf_page,receipt['visual_receipt'])
        require(fingerprint(receipt)==fingerprint(expected),'rebind_pair_receipt_mismatch')
        require(_parent_date(old,a)==_parent_date(fresh,b),'rebind_date_parent_changed')
        if a['parent_id'] in old_rows:require(old_rows[a['parent_id']]==b['parent_id'],'rebind_old_row_ambiguous')
        if b['parent_id'] in new_rows:require(new_rows[b['parent_id']]==a['parent_id'],'rebind_new_row_ambiguous')
        old_rows[a['parent_id']]=b['parent_id'];new_rows[b['parent_id']]=a['parent_id']
        require(not a['value'].get('daily_row_id') or a['value']['daily_row_id']==b['parent_id'],'rebind_explicit_daily_row_requires_migration')
        raw_alias[b['value']['event_id']]=a['value']['event_id']
        replacements[b['id']]=dict(deepcopy(a),anchor=deepcopy(b['anchor']),parent_id=b['parent_id'])
    result=deepcopy(candidate);page=v3._page(result,ref)
    page['entities']=[replacements.get(e['id'],e) for e in page['entities']]
    # Keep old event ordering exactly. New READY ordinal may need renumbering if
    # the fresh parser's order collides with retained historical source ordinals.
    occupied={e['value'].get('_semantic_order') for p in original['pages'] for e in p['entities'] if e['type']=='event'}
    next_order=max((x for x in occupied if type(x) is int),default=0)+1
    for e in page['entities']:
        if e['id'] in new_only and e['value'].get('_semantic_order') in occupied:
            e['value']['_semantic_order']=next_order;occupied.add(next_order);next_order+=1
    page['page_record']['_semantic_order']=old['page_record']['_semantic_order']
    _recover_context(page,raw_alias)
    validate_document(result)
    return result


def _verify_roi(proposal,approval):
    """Each unverified ROI needs an explicit independent non-punch disposition."""
    expected={str(p['word_index']):p for p in proposal.get('proposals',[])}
    unresolved=proposal['summary'].get('regional_recovery',{}).get('unresolved',0)
    require(not proposal['summary'].get('regional_recovery',{}).get('deferred',0),'rebind_roi_budget_deferred')
    require(len(expected)==unresolved and set(expected)==set(approval['roi']),'rebind_roi_disposition_missing')
    for key,p in expected.items():
        item=approval['roi'][key]
        require(set(item)=={'proposal_sha256','disposition','reason','visual_receipt'} and item['proposal_sha256']==fingerprint(p)
            and item['disposition']=='VERIFIED_NON_PUNCH' and isinstance(item['reason'],str) and item['reason'].strip() and v3._sha(item['visual_receipt']),'rebind_roi_disposition_unverified')


def _preview(proposal,approval):
    require(set(approval)=={'proposal_sha256','reviewer','visual_raster_sha256','events','gaps','rebind','roi'},'rebind_approval_scope')
    identity,candidate,run=v3._preview(proposal,{k:v for k,v in approval.items() if k not in ('rebind','roi')})
    _verify_roi(proposal,approval)
    return identity,candidate,run


def verify_rebind_sidecar(root,proof):
    receipt=proof['derived_page'];seal=v3.load_json(str(v3._sidecar(root,receipt['sidecar_sha256'])))
    require(seal.get('schema')==CONTRACT and seal.get('checksum')==receipt['sidecar_sha256'] and fingerprint({k:v for k,v in seal.items() if k!='checksum'})==seal['checksum'],'corrupt_rebind_sidecar')
    proposal,approval=seal['proposal'],seal['approval'];identity,_,_=_preview(proposal,approval)
    require(proposal['checksum']==receipt['proposal_sha256'] and fingerprint(approval)==receipt['approval_sha256'] and identity['source']==receipt['source_sha256'] and identity['raw']==receipt['raw_extract_sha256']
        and fingerprint(seal['candidate'])==proof['digest'] and fingerprint(proposal['layout'])==receipt['new_layout_sha256'],'rebind_sidecar_manifest_mismatch')


def _verify_transition(before,after,mapping,new_only):
    old=v3._events(before);new=v3._events(after)
    require(set(new)==set(old)|set(new_only),'rebind_event_identity_set_changed')
    for ident,e in old.items():
        n=new[ident];r=mapping[ident]
        require(fingerprint({k:v for k,v in e.items() if k not in ('anchor','parent_id')})==fingerprint({k:v for k,v in n.items() if k not in ('anchor','parent_id')})
            and fingerprint(n['anchor'])==r['new_anchor_sha256'] and fingerprint(e['anchor'])==r['old_anchor_sha256'] and n['parent_id']==r['new_parent'],'rebind_prior_ready_identity_changed')


def _apply(ws,db,lot,old,root,proposal,approval,source,recovery):
    import pymupdf
    identity,candidate,run=_preview(proposal,approval);req=identity['request'];ref=req['ref'];number=req['page'];key=candidate['document_id']
    require(req['lot']==lot and req['expected_revision']==ws._revision(db) and ws._doc(db,lot,ref)==key and old['storage']=='sqlite','rebind_stale_identity')
    require(run['parser_fingerprint']==fingerprint([current_parser(),run['config']]) and identity['parser']==current_parser(),'rebind_parser_changed')
    original=ws._baseline(db,lot,key,parsed=old)[0][0];before=v3._page(original,ref);fresh=v3._page(candidate,ref)
    require(fingerprint(original)==identity['parsed']==old['document_hashes'][key] and not ws._sources(db,lot,key) and source_rows_digest(db,lot,key)==identity['sources'],'rebind_sources_or_prior_changed')
    require(ref not in v3.scoped_page_proofs(old,key),'rebind_prior_page_scope_requires_migration')
    verify_scope_manifest(old);v3.verify_derived_receipts(root,old)
    require(file_digest(source['pdf'])==identity['source']==source['source_sha256']==original['source_digest']==candidate['source_digest'] and file_digest(source['document'])==identity['raw'] and Path(source['doc_json']).name==req['doc'],'rebind_source_changed')
    require(v3.visual_raster_digest(source['pdf'],number)==approval['visual_raster_sha256'],'rebind_visual_raster_changed')
    raw=v3.load_json(str(source['document']));file_id=raw['source']['file_id'];entries=recovery.get(file_id,[])
    require(not entries and fingerprint(entries)==identity['overlay'] and raw['extraction']['source_sha256']==identity['source'],'rebind_overlay_requires_migration')
    require(fingerprint({k:v for k,v in original.items() if k!='pages'})==fingerprint({k:v for k,v in candidate.items() if k!='pages'}) and [p['page_ref'] for p in original['pages']]==[p['page_ref'] for p in candidate['pages']],'rebind_candidate_scope_changed')
    require(all(p['page_ref']==ref or fingerprint(p)==fingerprint(n) for p,n in zip(original['pages'],candidate['pages'])),'rebind_sibling_changed')
    old_layout=raw_page_layout(raw,number);new_layout=proposal['layout'];new_hash=fingerprint(new_layout)
    require(old_layout is not None and frozen_page_layout(raw,before,before,ref,number)==old_layout and frozen_page_layout(raw,fresh,fresh,ref,number)==new_layout and fingerprint(proposal['raw_layout'])==new_hash and fingerprint(old_layout)!=new_hash,'rebind_layout_unverified')
    require(fresh['page_record'].get('parser_run',{}).get('run_id')==run['run_id'],'rebind_parser_origin')
    new_events=v3._events(fresh)
    require(all(e['value'].get('source_file_id')==file_id and str(e['value'].get('source_page_no'))==str(number) for e in list(v3._events(before).values())+list(new_events.values())),'rebind_event_source_identity')
    for ident,item in approval['events'].items():
        event=new_events[ident];attrs=event_attributes(event);anchor=event['anchor']
        require(set(item)=={'entity_sha256','visual_receipt','source_sha256','layout_sha256','anchor_sha256','date','time','direction'} and v3._sha(item['visual_receipt']) and item['entity_sha256']==fingerprint(event) and item['source_sha256']==identity['source'] and item['layout_sha256']==new_hash==anchor['layout_revision'] and item['anchor_sha256']==fingerprint(anchor) and all(attrs[k]==item[k] for k in ('date','time','direction')),'rebind_approved_addition_mismatch')
        require(fingerprint(asdict(Anchors(new_layout).locate(event['value'],event=True)))==fingerprint(anchor) and event_pairing_status(event)=='READY','rebind_addition_anchor_unverified')
        _parent_date(fresh,event)
        require(all(event['provenance'].get(k)==run[v] for k,v in (('parser_version','parser_version'),('parser_run_id','run_id'),('code_fingerprint','code_fingerprint'))),'rebind_addition_run_identity')
    with pymupdf.open(source['pdf']) as pdf:
        normalized=normalize(original,candidate,ref,approval,pdf[number-1])
    target=v3._page(normalized,ref);_verify_transition(before,target,approval['rebind'],approval['events'])
    require(v3._gap_delta(before,target)==approval['gaps']['parsed'],'rebind_parsed_gap_disposition')
    _protect_manual_gap_dispositions(before,target)
    payload=dict(schema=CONTRACT,proposal=proposal,approval=approval,candidate=normalized);seal=dict(payload,checksum=fingerprint(payload))
    info=v3._manifest(old,normalized,identity,run,seal,original,ref,number)
    scope=info['scoped_parser'];scope['documents'][key]['contract']=CONTRACT;scope['documents'][key]['patch']='derived-page-geometry-rebind-v1'
    info['parser_revision']=fingerprint([old['parser_revision'],scope]);info['generation']=fingerprint([MANIFEST_SCHEMA,old['generation'],info['parser_revision'],info['document_hashes']]);verify_scope_manifest(info)
    prior=_page_projections(db,lot,[p['page_ref'] for p in original['pages']]);old_detail,_=_decode_projection(prior[ref]);before_all=_full_ready(db,lot);sources_digest=source_rows_digest(db,lot)
    projected=build_document(lot,normalized,dict(info,document_hashes={key:fingerprint(normalized)}),[]);new_raw=_projection_map(projected)
    retained={k:v for k,v in prior.items() if k!=ref}
    require(set(prior)==set(new_raw) and all(_unchanged_projection(v,new_raw[k]) for k,v in retained.items()),'rebind_sibling_projection_changed')
    new_detail,_=_decode_projection(new_raw[ref]);old_effective=old_detail['page'];new_effective=new_detail['page']
    _verify_transition(old_effective,new_effective,approval['rebind'],approval['events'])
    for ident,item in approval['events'].items():
        event=v3._events(new_effective)[ident];attrs=event_attributes(event)
        require(event_pairing_status(event)=='READY' and all(attrs[k]==item[k] for k in ('date','time','direction')) and fingerprint(event['anchor'])==item['anchor_sha256'],'rebind_effective_addition_changed')
    _protect_manual_gap_dispositions(old_effective,new_effective)
    require(v3._gap_delta(old_effective,new_effective)==approval['gaps']['effective'] and fingerprint(old_detail['decisions'])==fingerprint(new_detail['decisions']) and fingerprint(old_effective.get('entity_revisions',[]))==fingerprint(new_effective.get('entity_revisions',[])),'rebind_effective_gap_or_decision_changed')
    require(frozen_page_layout(raw,target,new_effective,ref,number)==new_layout,'rebind_effective_geometry_unverified')
    _replace_in_place(db,lot,normalized,{ref});ws._write_projection(db,lot,projected,identities(fingerprint(normalized),[],proof_packets=proof_document(info,key)));_retain_projection_bytes(db,lot,retained)
    after_all=_full_ready(db,lot)
    require(set(after_all)==set(before_all)|{(ref,e) for e in approval['events']} and all(after_all[k]==v for k,v in before_all.items()) and source_rows_digest(db,lot)==sources_digest,'rebind_ready_payload_or_sources_changed')
    require(fingerprint(ws._baseline(db,lot,key,parsed=info)[0][0])==fingerprint(normalized),'rebind_stored_doc_changed')
    db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump(info),lot))
    ws._record(db,'protected_derived_geometry_rebind',lot,detail=dict(ref=ref,previous=old['generation'],generation=info['generation'],added=len(approval['events']),rebound=len(approval['rebind']),receipt=seal['checksum']))
    return info,seal


def promote_geometry_rebind(root,proposal,approval):
    """Local explicit guarded apply; preview never calls it."""
    root=Path(root).resolve();path,lot=location(root);ws=Workspace(path);pointer=root/'parsed/run_manifest.json';pending=pending_path(root);identity,_,_=_preview(proposal,approval)
    with _locks(ws,lot,root):
        require(not pending.exists(),'rebind_pending_publication');recovery=load_approved(root,lot)
        with ws.transaction(write=True) as db:
            old=active(db,lot);require(v3.load_json(str(pointer))==old and old['extract_inventory']==inventory_token(db,lot),'rebind_pointer_changed');require_complete(db,lot);ws._require_projection(db,lot)
            require(old['parser'].get('ocr_recovery_revision')==(fingerprint(recovery) if recovery else None),'rebind_overlay_generation_changed')
            page=ws._parsed_page(db,lot,identity['request']['ref']);source=resolve_document(root,page['page_record']['source_file_id'])
            info,seal=_apply(ws,db,lot,old,root,proposal,approval,source,recovery)
            require(load_approved(root,lot)==recovery and old['extract_inventory']==inventory_token(db,lot) and file_digest(source['document'])==identity['raw'] and file_digest(source['pdf'])==identity['source'],'rebind_inputs_changed_during_promotion')
            v3._write_sidecar(root,seal);v3.verify_derived_receipts(root,info);v3.write_json(str(pending),dict(phase='scoped',old=old,new=info))
        v3.write_json(str(pointer),info);pending.unlink();return info
