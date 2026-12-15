import { link } from './explorer-route.js'

export function itemReference(r,data,stage,item) {
  const d=item.detail || {}
  return {
    lot:r.scope, stage, document_id:data.row.key, page_no:data.row.page,
    page_ref:data.row.ref, kind:item.kind, id:item.id,
    gap_id:item.kind==='semantic_gap' && !item.warningOnly && !item.decision && !item.pageIssue ? d.gap_id ?? item.id : undefined,
    event_id:item.kind==='semantic_event' ? d.event_id ?? item.id : d.event_id,
    integration_target:d.integration_target, type:d.type, reason:item.deliveryReason || item.decision?.reason || d.reason,
    date_method:item.decision?.date_method,
    status:item.gap_status, label:item.label, priority:item.category,
    warning:item.warningOnly ? item.priority_reason : undefined,
    decision_index:item.decision?.input_index,
    bbox:item.bbox, point:item.point, boxes:item.boxes
  }
}

export function itemLink(r,stage,item) {
  return link(r.scope,stage,{doc:r.doc,page:r.number},
    {from:'pages',focusItem:item.id,focusKind:item.kind})
}

export function findFocusedItem(groups,query) {
  if(query.focusItem==null || !query.focusKind) return null
  return Object.values(groups).flat().find(i=>String(i.id)===query.focusItem && i.kind===query.focusKind) || null
}

export function withoutItemFocus(query) {
  const {focusItem,focusKind,...rest}=query
  return rest
}
