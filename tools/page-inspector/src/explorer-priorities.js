export const categories = {
  critical:['Critica','#991b1b',.32,1.8],
  parser:['Eventi parser','#16a34a',.10,.7],
  ai:['Eventi AI','#7c3aed',.10,.7],
  high:['Alta priorità','#dc2626',.25,1.35],
  medium:['Media priorità','#ea580c',.15,.85],
  low:['Bassa priorità','#ca8a04',.06,.45],
  info:['Avvisi grafici','#64748b',.04,.55],
  resolved:['Gap risolti','#94a3b8',.04,.45]
}
export const defaults = {parser:true,ai:true,critical:true,high:true,medium:true,low:true,info:false,resolved:false}
export const important = {...defaults,parser:false,ai:false,low:false}
export function paint(item,category) {
  const [,color,opacity,weight]=categories[category]
  return {...item,category,color,opacity,weight,dashed:category==='info'||item.unverified}
}
export function classify(items,observations,decisions) {
  const groups={critical:[],high:[],medium:[],low:[],info:[],resolved:[],events:[],other:[]}
  for(const item of items) {
    if(item.kind==='semantic_gap') {
      const key=item.priority || (item.gap_status==='RESOLVED'?'resolved':'medium')
      groups[key].push(paint(item,key))
      continue
    }
    if(item.kind==='semantic_event') {
      const ai=item.origin==='ai_integration'
      groups.events.push(paint(item,ai?'ai':'parser'))
    } else if(item.kind==='semantic_date') groups.other.push(item)
    if(item.warning) groups.info.push(paint({...item,id:'warning-'+item.id,kind:'semantic_gap',
      priority_reason:item.warning,warningOnly:true},'info'))
  }
  for(const [index,d] of decisions.entries()) {
    if(!d.priority) continue
    const o=observations[d.input_index-1]
    groups[d.priority].push(paint({...o,kind:'semantic_gap',id:'decision-'+index,decision:d,
      label:o?.label || d.action,priority_reason:d.priority_reason},d.priority))
  }
  return groups
}
export function visibleItems(groups,filters) {
  const visible = groups.events.filter(e=>filters[e.category])
  if(filters.parser || filters.ai) visible.push(...groups.other)
  for(const key of ['resolved','info','low','medium','high','critical']) {
    if(filters[key]) visible.push(...groups[key])
  }
  return visible
}
