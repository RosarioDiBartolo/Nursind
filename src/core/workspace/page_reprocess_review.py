"""Read exact shadow review evidence and seal explicit per-item manual approval.

The separate apply service loads only the server-owned receipt and uses
protected promotion and targeted rollback backup. This module never publishes,
trusts an arbitrary client approval object, or accepts a blanket checkbox.
"""
from collections import Counter

import pymupdf
from core.documents.checkpoint_runtime import resolve_document
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.events.extraction.versioning import current_parser
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import file_digest,fingerprint
from core.semantic.models import event_pairing_status
from core.workspace import derived_page_admission as v3,derived_geometry_rebind as r
from core.workspace.page_reprocess import TERMINAL,snapshot
from core.workspace.semantic_geometry import frozen_page_layout,raw_page_layout

SCHEMA='nursind.page_reprocess.review.v1'
APPROVAL='nursind.page_reprocess.review_approval.v1'


def require(condition,reason):
    if not condition:raise ValueError(reason)


def _attrs(event):
    a=event_attributes(event)
    return {k:a[k] for k in ('date','time','direction')}


def _region(layout, anchor, page):
    if not anchor.get('boxes'):return None
    try:clip=r.physical_box(layout,anchor,page)
    except (ValueError,TypeError):return None
    return [clip.x0/page.rect.width,clip.y0/page.rect.height,clip.x1/page.rect.width,clip.y1/page.rect.height]


def _box_region(layout,box,page):
    from core.documents.ocr_recovery_reader import source_box
    clip,_=source_box(layout,page,box)
    return [clip.x0/page.rect.width,clip.y0/page.rect.height,clip.x1/page.rect.width,clip.y1/page.rect.height]


def _event(event,layout,page):
    return dict(id=event['id'],value=_attrs(event),event_ts=event['value'].get('event_ts'),literal_text=event['value'].get('event_raw'),
        entity_sha256=fingerprint(event),anchor_sha256=fingerprint(event['anchor']),layout_boxes=event['anchor'].get('boxes',[]),
        original_pdf_region=_region(layout,event['anchor'],page),parent=event['parent_id'])


def _gap_info(page):
    return {g['gap_id']:dict(reason=g.get('reason'),status=g.get('status'),type=g.get('type'),boxes=g.get('anchor',{}).get('boxes',[]),digest=fingerprint(g)) for g in page['gaps']}


def _gap_review(before,after,stage,old_layout,new_layout,pdf_page):
    a,b=_gap_info(before),_gap_info(after)
    for records,layout in ((a,old_layout),(b,new_layout)):
        for item in records.values():
            regions=[]
            for x0,y0,x1,y1 in item['boxes']:
                try:regions.append(_box_region(layout,[x0*layout['width'],y0*layout['height'],x1*layout['width'],y1*layout['height']],pdf_page))
                except (ValueError,TypeError):continue
            item['original_pdf_regions']=regions
    return [dict(id=key,stage=stage,before=a.get(key),after=b.get(key),before_sha256=delta['before'],after_sha256=delta['after'])
            for key,delta in v3._gap_delta(before,after).items()]


def _sealed_item(item,proposal):
    return {**item,'item_token':fingerprint([proposal,item])}


def _load(manager,job):
    state=manager.get(job)
    require(state['status'] in TERMINAL and state.get('proposal_ref')==job,'review_candidate_unavailable')
    proposal=v3.load_json(str(manager._folder(job)/'proposal.json'))
    require(proposal.get('schema')==v3.SHADOW and proposal.get('checksum')==fingerprint({k:v for k,v in proposal.items() if k!='checksum'}),'review_proposal_corrupt')
    return proposal


def build_review(manager,job):
    p=_load(manager,job);i=p['identity'];q=i['request'];root=manager.catalog.lots[q['lot']]
    base=snapshot(manager.workspace,q['lot'],q['ref'],q['expected_revision']);old=base['detail']['parsed'];new=v3._page(p['candidate'],q['ref']);ref=q['ref'];number=q['page']
    require(fingerprint(base['doc'])==i['parsed'] and base['source_rows_digest']==i['sources'],'review_baseline_changed')
    source=resolve_document(root,old['page_record']['source_file_id'])
    require(file_digest(source['pdf'])==i['source']==source['source_sha256'] and file_digest(source['document'])==i['raw'],'review_source_changed')
    raw=v3.load_json(str(source['document']));entries=load_approved(root,q['lot']).get(old['page_record']['source_file_id'],[])
    require(fingerprint(entries)==i['overlay'] and current_parser()==i['parser'],'review_runtime_or_overlay_changed')
    raw_layout=raw_page_layout(raw,number);old_layout=frozen_page_layout(raw,old,old,ref,number);new_layout=p['layout'];require(old_layout is not None and frozen_page_layout(raw,new,new,ref,number)==new_layout,'review_geometry_unverified')
    old_events=v3._events(old);new_events=v3._events(new);eligible=True;reasons=[]
    if old_layout!=raw_layout or base['sources'] or entries or base['doc']['document_id'] in base['manifest'].get('scoped_parser',{}).get('documents',{}):eligible=False;reasons.append('protected_source_or_prior_scope')
    if any(event_pairing_status(e)!='READY' for e in list(old_events.values())+list(new_events.values())):eligible=False;reasons.append('nonready_event_requires_migration')
    if old_events and new['gaps']:eligible=False;reasons.append('new_gap_geometry_requires_migration')
    a=Counter(r.literal(e) for e in old_events.values());b=Counter(r.literal(e) for e in new_events.values())
    if any(n!=1 for n in list(a.values())+list(b.values())):eligible=False;reasons.append('duplicate_literal_requires_migration')
    pairs=[];additions=[];mapped=set();roi=[];row_pairs={};reverse_rows={}
    by_new={r.literal(e):e for e in new_events.values()};candidates_hash=p['checksum'];new_hash=fingerprint(new_layout)
    with pymupdf.open(source['pdf']) as pdf:
        page=pdf[number-1]
        for ident,e in old_events.items():
            n=by_new.get(r.literal(e))
            if n is None:
                eligible=False;reasons.append('prior_value_missing');continue
            # Structural proof only, not a visual approval. Never save dummy receipt.
            try:
                proof=r.pair_receipt(e,n,old_layout,new_layout,page,fingerprint(['review_shape_only',ident,n['id']]))
                proof.pop('visual_receipt');r._parent_date(old,e);r._parent_date(new,n)
                require(not e['value'].get('daily_row_id') or e['value']['daily_row_id']==n['parent_id'],'review_explicit_row_migration')
                require(row_pairs.get(e['parent_id'],n['parent_id'])==n['parent_id'] and reverse_rows.get(n['parent_id'],e['parent_id'])==e['parent_id'],'review_row_mapping_ambiguous')
                row_pairs[e['parent_id']]=n['parent_id'];reverse_rows[n['parent_id']]=e['parent_id']
            except ValueError:
                eligible=False;reasons.append('physical_pair_unverified');continue
            mapped.add(n['id']);pairs.append(_sealed_item(dict(id=ident,old=_event(e,old_layout,page),new=_event(n,new_layout,page),geometry_proof=proof),candidates_hash))
        for ident,e in new_events.items():
            if ident in mapped:continue
            item=_event(e,new_layout,page)
            if item['original_pdf_region'] is None or ident in old_events:eligible=False;reasons.append('addition_anchor_or_identity_unverified')
            additions.append(_sealed_item(item,candidates_hash))
        for item in p.get('proposals',[]):
            box=item['bbox']
            try:region=_box_region(new_layout,box,page)
            except (ValueError,TypeError):region=None;eligible=False;reasons.append('roi_geometry_unverified')
            roi.append(_sealed_item(dict(id=str(item['word_index']),raw=item.get('original'),status=item.get('status'),scope=item.get('candidate_scope'),proposal_sha256=fingerprint(item),layout_bbox=box,original_pdf_region=region),candidates_hash))
    if len(pairs)!=len(old_events) or not additions:eligible=False;reasons.append('no_complete_additive_mapping')
    if not old_events and roi:eligible=False;reasons.append('eventless_roi_requires_review_migration')
    if p.get('summary',{}).get('regional_recovery',{}).get('deferred',0):eligible=False;reasons.append('roi_budget_deferred')
    if fingerprint(old_layout)==new_hash:eligible=False;reasons.append('unchanged_geometry_not_derived')
    try:
        v3._protect_manual_gap_dispositions(old,new);v3._protect_manual_gap_dispositions(base['detail']['page'],p['effective_preview'])
    except ValueError:
        eligible=False;reasons.append('protected_manual_gap_changed')
    with pymupdf.open(source['pdf']) as pdf:
        gaps=[_sealed_item(x,candidates_hash) for x in _gap_review(old,new,'parsed',old_layout,new_layout,pdf[number-1])+_gap_review(base['detail']['page'],p['effective_preview'],'effective',old_layout,new_layout,pdf[number-1])]
    result=dict(schema=SCHEMA,job_id=job,request=q,proposal_sha256=candidates_hash,source_sha256=i['source'],new_layout_sha256=new_hash,
        original_raster_sha256=v3.visual_raster_digest(source['pdf'],number),layout_rotation=new_layout.get('rotation_ccw',0),
        eligible_for_visual_review=eligible,apply_supported=eligible,reasons=sorted(set(reasons)),additions=additions,rebind=pairs,gaps=gaps,roi=roi,
        publication='shadow',summary=p['summary'])
    result['review_token']=fingerprint(result)
    return result


def _decision_map(items,decisions):
    require(isinstance(decisions,list) and len(decisions)==len(items),'review_decisions_incomplete')
    by={d.get('item_token'):d for d in decisions if isinstance(d,dict)}
    require(set(by)=={i['item_token'] for i in items},'review_item_token_mismatch')
    return by


def seal_manual_review(manager,request):
    require(set(request)=={'job_id','review_token','expected_revision','events','rebind','gaps','roi'} and type(request['expected_revision']) is int,'invalid_review_request')
    view=build_review(manager,request['job_id']);require(view['eligible_for_visual_review'] and view['review_token']==request['review_token'] and view['request']['expected_revision']==request['expected_revision'],'review_stale_or_ineligible')
    approval=dict(proposal_sha256=view['proposal_sha256'],reviewer='workspace_operator_manual_visual',visual_raster_sha256=view['original_raster_sha256'],events={},gaps={'parsed':{},'effective':{}})
    def visual_receipt(item,d):
        return fingerprint([APPROVAL,view['review_token'],view['original_raster_sha256'],item['item_token'],d])
    decisions=_decision_map(view['additions'],request['events'])
    for item in view['additions']:
        d=decisions[item['item_token']];require(set(d)=={'item_token','observed','confirmed'} and d['confirmed'] is True and d['observed']==item['value'],'review_event_literal_not_confirmed')
        approval['events'][item['id']]=dict(entity_sha256=item['entity_sha256'],visual_receipt=visual_receipt(item,d),source_sha256=view['source_sha256'],layout_sha256=view['new_layout_sha256'],anchor_sha256=item['anchor_sha256'],**item['value'])
    decisions=_decision_map(view['rebind'],request['rebind']);mapping={}
    for item in view['rebind']:
        d=decisions[item['item_token']];require(set(d)=={'item_token','observed','confirmed'} and d['confirmed'] is True and d['observed']==item['new']['value']==item['old']['value'],'review_rebind_literal_not_confirmed')
        mapping[item['id']]={**item['geometry_proof'],'visual_receipt':visual_receipt(item,d)}
    decisions=_decision_map(view['gaps'],request['gaps'])
    for item in view['gaps']:
        d=decisions[item['item_token']];require(set(d)=={'item_token','confirmed','reason'} and d['confirmed'] is True and isinstance(d['reason'],str) and d['reason'].strip() and len(d['reason'])<=1000,'review_gap_disposition_not_confirmed')
        approval['gaps'][item['stage']][item['id']]=dict(before=item['before_sha256'],after=item['after_sha256'])
    decisions=_decision_map(view['roi'],request['roi']);roi={}
    for item in view['roi']:
        d=decisions[item['item_token']];require(set(d)=={'item_token','disposition','reason'} and d['disposition']=='VERIFIED_NON_PUNCH' and isinstance(d['reason'],str) and d['reason'].strip() and len(d['reason'])<=1000,'review_unresolved_roi')
        roi[item['id']]=dict(proposal_sha256=item['proposal_sha256'],disposition=d['disposition'],reason=d['reason'],visual_receipt=visual_receipt(item,d))
    if mapping:approval.update(rebind=mapping,roi=roi)
    else:require(not roi,'review_eventless_roi_requires_review_migration')
    # Store immutable exact receipt, only in job state. No Workspace write.
    data=dict(schema=APPROVAL,job_id=view['job_id'],review_token=view['review_token'],proposal_sha256=view['proposal_sha256'],expected_revision=view['request']['expected_revision'],approval=approval,decisions=request)
    receipt=fingerprint(data);path=manager._folder(view['job_id'])/f'approval-{receipt}.json'
    if path.exists():require(fingerprint(v3.load_json(str(path)))==fingerprint(dict(data,checksum=receipt)),'review_receipt_collision')
    else:v3.write_json(str(path),dict(data,checksum=receipt))
    return dict(status='APPROVAL_SEALED',job_id=view['job_id'],receipt_id=receipt,publication='shadow',apply_supported=True)
