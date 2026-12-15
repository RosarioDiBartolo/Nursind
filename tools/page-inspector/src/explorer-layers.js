import { eventCategory } from './explorer-priorities.js'

// Reported coordinates are normalized on the rendered PDF, before layout rotation.
function position(data, reported) {
  const turn = ([x,y]) => {
    const p = {0:[x,y],90:[y,1-x],180:[1-x,1-y],270:[1-y,x]}[data.rotation_ccw || 0]
    return p && [p[0]*data.width,p[1]*data.height]
  }
  const valid = (p,n) => Array.isArray(p) && p.length===n && p.every(v=>Number.isFinite(v)&&v>=0&&v<=1)
  const b = reported?.bbox
  if (valid(b,4) && b[2]>b[0] && b[3]>b[1]) {
    const a=turn(b.slice(0,2)), z=turn(b.slice(2))
    if (a && z) return {bbox:[Math.min(a[0],z[0]),Math.min(a[1],z[1]),Math.max(a[0],z[0]),Math.max(a[1],z[1])]}
  }
  return valid(reported?.point,2) ? {point:turn(reported.point)} : {}
}

export function viewItems(data, mode) {
  if (mode==='ai') return (data.semantic.ai || []).map((o,i)=>({
    id:i,kind:'ai',label:[o.date||o.day,o.direction,o.time||o.value||o.type].filter(Boolean).join(' '),unverified:true,...(data.semantic.effective?.layout_matches ? position(data,o) : {})
  }))
  const layer=data.semantic[mode]
  if (!layer) return []
  if (mode!=='effective') return layer.items
  return layer.items.map(item=>{
    if (item.kind!=='semantic_event' || eventCategory(item)==='parser') return item
    const event=item.detail
    const evidence=event.ai_evidence
    const reported=event.observed_position || {bbox:evidence?.reported_bbox}
    const fallback=layer.layout_matches && !item.bbox && !item.point && !item.boxes?.length
      ? position(data,reported) : {}
    return {...item,...fallback,unverified:Boolean(fallback.bbox||fallback.point ||
      (evidence?.position_verification==='unverified' && event.observed_position))}
  })
}
