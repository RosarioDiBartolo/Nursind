export const categories = {
  critical:['Critica','#991b1b',.32,1.8],
  parser:['Estrazione euristica','#16a34a',.10,.7],
  manual:['Integrazioni manuali','#2563eb',.12,.85],
  ai:['Integrazioni AI','#7c3aed',.10,.7],
  high:['Alta priorità','#dc2626',.25,1.35],
  medium:['Media priorità','#ea580c',.15,.85],
  low:['Bassa priorità','#ca8a04',.06,.45],
  info:['Avvisi grafici','#64748b',.04,.55],
  resolved:['Gap risolti','#94a3b8',.04,.45]
}
export const defaults = {parser:true,manual:true,ai:true,critical:true,high:true,medium:true,low:true,info:false,resolved:false}
export const important = {...defaults,parser:false,manual:false,ai:false,low:false}
export function paint(item,category) {
  const [,color,opacity,weight]=categories[category]
  return {...item,category,color,opacity,weight,dashed:category==='info'||item.unverified}
}
export const eventLevels=['parser','manual','ai']
export const gapLevels=['critical','high','medium','low','info','resolved']
export function eventCategory(item) {
  const sources=[item.origin,...['date','time','direction'].map(k=>item.detail?.attribute_provenance?.[k]?.origin)]
  if(sources.includes('manual_integration')) return 'manual'
  if(sources.includes('ai_integration')) return 'ai'
  return 'parser'
}
export function classify(items,observations,decisions,selection=null) {
  const groups={critical:[],high:[],medium:[],low:[],info:[],resolved:[],events:[],other:[]}
  for(const item of items) {
    if(item.kind==='semantic_gap') {
      const key=item.priority || (item.gap_status==='RESOLVED'?'resolved':'medium')
      groups[key].push(paint(item,key))
      continue
    }
    if(item.kind==='semantic_event') {
      groups.events.push(paint(item,eventCategory(item)))
    } else if(item.kind==='semantic_date') groups.other.push(item)
    if(item.warning) groups.info.push(paint({...item,id:'warning-'+item.id,kind:'semantic_gap',
      priority_reason:item.warning,warningOnly:true},'info'))
  }
  const residual=new Map((selection?.unrecovered||[]).map(i=>[i.input_index,i]))
  const emitted=new Set()
  for(const [index,d] of decisions.entries()) {
    const issue=residual.get(d.input_index)
    if(issue) {
      if(!emitted.has(issue.input_index)) groups[issue.priority].push(residualItem(issue,observations,d,index))
      emitted.add(issue.input_index)
      continue
    }
    if(!d.priority || (selection && d.input_index==null && d.action==='skipped')) continue
    const o=observations[d.input_index-1]
    groups[d.priority].push(paint({...o,kind:'semantic_gap',id:'decision-'+index,decision:d,
      label:o?.label || d.action,priority_reason:d.priority_reason},d.priority))
  }
  for(const issue of residual.values())
    if(!emitted.has(issue.input_index)) groups[issue.priority].push(residualItem(issue,observations,null,-1))
  for(const [reason,count] of Object.entries(selection?.page_issues||{})) {
    const priority=selection.page_priorities[reason]
    groups[priority].push(paint({id:'delivery-page-'+reason,kind:'semantic_gap',
      label:reason+' · '+count,priority_reason:reason,deliveryReason:reason,
      pageIssue:true,detail:{reason,count}},priority))
  }
  return groups
}
export function visibleItems(groups,filters) {
  const visible = groups.events.filter(e=>filters[e.category])
  if(filters.parser || filters.manual || filters.ai) visible.push(...groups.other)
  for(const key of ['resolved','info','low','medium','high','critical']) {
    if(filters[key]) visible.push(...groups[key])
  }
  return visible
}


// Severity and membership come from the backend, not from the display filter.
function residualItem(issue,observations,decision,index) {
  const o=observations[issue.input_index-1]
  return paint({...o,kind:'semantic_gap',
    id:index>=0?'decision-'+index:'delivery-observation-'+issue.input_index,
    label:o?.label||[issue.direction,issue.time].filter(Boolean).join(' '),
    decision:{...(decision||{input_index:issue.input_index,action:'unresolved'}),
      reason:issue.reason,date_method:issue.date_method||decision?.date_method},
    deliveryReason:issue.reason,priority_reason:issue.reason},issue.priority)
}
export function scopedGroups(groups, scope, selection) {
  if(scope==='all') return groups
  const result=Object.fromEntries(Object.keys(groups).map(k=>[k,[]]))
  if(scope==='resolved') {result.resolved=groups.resolved;return result}
  const ids=new Set(selection?.gap_ids||[])
  for(const k of ['critical','high','medium','low','info']) {
    result[k]=groups[k].filter(i=>scope==='open'
      ? !i.warningOnly&&(i.gap_status==='OPEN'||i.decision||i.pageIssue)
      : !!selection&&(i.deliveryReason||(!i.decision&&!i.warningOnly&&ids.has(i.id))))
  }
  return result
}

export function filteredGroups(groups,filters) {
  return {...groups, events:groups.events.filter(i=>filters[i.category]),
    other:eventLevels.some(k=>filters[k])?groups.other:[],
    ...Object.fromEntries(gapLevels.map(k=>[k,filters[k]?groups[k]:[]]))}
}
export function filterCounts(groups) {
  return Object.fromEntries([...eventLevels.map(k=>[k,groups.events.filter(i=>i.category===k).length]),
    ...gapLevels.map(k=>[k,groups[k].reduce((n,i)=>n+(i.pageIssue?i.detail.count:1),0)])])
}
export function toggleGroup(filters,keys,checked) {
  return {...filters,...Object.fromEntries(keys.map(k=>[k,checked]))}
}


// A delivery preset is an exact membership filter plus ordinary visibility
// checkboxes. Derive its checks for each page (including pages with no gaps).
export function deliveryPreset(groups, selection) {
  const available=selection?scopedGroups(groups,'delivery',selection):groups
  const filters=Object.fromEntries([...eventLevels,...gapLevels].map(k=>[k,
    gapLevels.includes(k)&&available[k].length>0]))
  return {available,filters}
}
