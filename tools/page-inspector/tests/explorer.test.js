import test from 'node:test'
import assert from 'node:assert/strict'
import { link, routeFor } from '../src/explorer-route.js'

test('nested lots, encoded filenames and filters round trip without historical links',()=>{
  const scope = 'Blocco 2-input/COSENZA/Sotto lotto'
  const row = {doc:'a #%+.json',page:4}
  const query = {generation:'a'.repeat(64),zero:'1',employee:'B + C'}
  const url = new URL(link(scope,'effective',row,query),'http://localhost')
  const r = routeFor(url.pathname,url.search,[scope+'/artifacts'])
  assert.equal(r.lot,scope+'/artifacts')
  assert.equal(r.doc,row.doc)
  assert.equal(r.number,'4')
  assert.deepEqual(r.query,{zero:'1',employee:'B + C'})
  assert.equal(url.searchParams.has('generation'),false)
  assert.equal(routeFor(url.pathname,'?generation='+query.generation,[scope+'/artifacts']).query.generation,undefined)
})

test('direct views and invalid addresses',()=>{
  const lots = ['Run/Lot/artifacts']
  assert.equal(routeFor('/runs/Run/Lot/artifacts/parsed','',lots).stage,'parsed')
  assert.equal(routeFor('/runs/Run/Lot/artifacts/effective/to-review','',lots).view,'to-review')
  for(const path of ['bad','effective/docs/doc/pages/0','effective/docs/%2F/pages/1'])
    assert.throws(()=>routeFor('/runs/Run/Lot/artifacts/'+path,'',lots))
})

import { viewItems } from '../src/explorer-layers.js'

test('effective overlays retain canonical positions and isolate unverified AI evidence',()=>{
  const event={kind:'semantic_event',origin:'ai_integration',detail:{observed_position:{bbox:[.1,.2,.3,.4]}}}
  const gap={kind:'semantic_gap',id:'g',gap_status:'OPEN',label:'event OPEN'}
  const data={width:100,height:200,semantic:{
    parsed:{items:[gap]},effective:{layout_matches:true,items:[event,gap]}}}
  const [ai,published]=viewItems(data,'effective')
  assert.deepEqual(ai.bbox,[10,40,30,80])
  assert.equal(ai.unverified,true)
  assert.equal(published.gap_status,'OPEN')
  assert.equal(viewItems(data,'parsed')[0].gap_status,'OPEN')
  assert.equal(viewItems(data,'effective')[1].gap_status,'OPEN')
  data.rotation_ccw=90
  assert.deepEqual(viewItems(data,'effective')[0].bbox,[20,140,40,180])
  data.semantic.effective.layout_matches=false
  assert.equal(viewItems(data,'effective')[0].bbox,undefined)
  data.semantic.effective.layout_matches=true
  event.bbox=[1,2,3,4]
  assert.deepEqual(viewItems(data,'effective')[0].bbox,event.bbox)
})

import { classify, defaults, important, visibleItems, scopedGroups } from '../src/explorer-priorities.js'

test('critical missing punch candidates stay visible over inferred and expected signals',()=>{
  const items=['critical','medium','low'].map(priority=>({kind:'semantic_gap',priority}))
  const groups=classify(items,[],[])
  assert.deepEqual(visibleItems(groups,important).map(i=>i.category),['medium','critical'])
  assert.deepEqual(visibleItems(groups,{...defaults,critical:false}).map(i=>i.category),['low','medium'])
})

test('display filters keep high and medium issues separate from events and warnings',()=>{
  const gaps=['high','medium','low','resolved'].map(priority=>({kind:'semantic_gap',priority}))
  const event={kind:'semantic_event',origin:'ai_integration',warning:'Unverified'}
  const groups=classify([...gaps,event],[],[{priority:'medium',action:'unresolved'}])
  assert.deepEqual(visibleItems(groups,defaults).map(i=>i.category),['ai','low','medium','medium','high'])
  assert.deepEqual(visibleItems(groups,important).map(i=>i.category),['medium','medium','high'])
  assert.equal(groups.info.length,1)
  assert.equal(groups.resolved.length,1)
  assert.ok(groups.high[0].opacity>groups.medium[0].opacity && groups.medium[0].opacity>groups.low[0].opacity)
})

import { itemReference,itemLink,findFocusedItem,withoutItemFocus } from '../src/explorer-reference.js'

test('individual gap reference contains canonical identity and a round-trip focused link',()=>{
  const r={scope:'Block/Lot',doc:'a #.json',number:'2'}
  const data={row:{key:'document-id',page:2,ref:'page-ref'}}
  const gap={kind:'semantic_gap',id:'gap:1',gap_status:'OPEN',detail:{gap_id:'gap:1',integration_target:'target',reason:'missing_event'}}
  const ref=itemReference(r,data,'effective',gap)
  assert.equal(ref.gap_id,'gap:1')
  assert.equal(ref.page_ref,'page-ref')
  assert.equal(ref.integration_target,'target')
  assert.equal(ref.document_id,'document-id')
  const url=new URL(itemLink(r,'effective',gap),'http://localhost')
  const route=routeFor(url.pathname,url.search,['Block/Lot/artifacts'])
  assert.equal(route.doc,r.doc)
  assert.equal(route.number,'2')
  const groups=classify([gap],[],[])
  assert.equal(findFocusedItem(groups,route.query).id,gap.id)
  assert.equal(findFocusedItem(groups,{...route.query,focusKind:'semantic_event'}),null)
  assert.deepEqual(withoutItemFocus(route.query),{from:'pages'})
})
test('warning references do not claim a canonical gap id',()=>{
  const data={row:{key:'d',page:1,ref:'p'}}
  const warning={kind:'semantic_gap',id:'warning-e',warningOnly:true,detail:{event_id:'e'}}
  assert.equal(itemReference({scope:'L'},data,'effective',warning).gap_id,undefined)
  assert.equal(itemReference({scope:'L'},data,'effective',warning).event_id,'e')
})


test('delivery scope contains exact residual observation indices and gap ids only',()=>{
  const items=[
    {kind:'semantic_gap',id:'selected',priority:'critical',gap_status:'OPEN'},
    {kind:'semantic_gap',id:'other',priority:'critical',gap_status:'OPEN'},
    {kind:'semantic_gap',id:'resolved',priority:'resolved',gap_status:'COVERED'},
    {kind:'semantic_event',id:'e',origin:'parser',warning:'Unverified'}
  ]
  const observations=[{label:'E 07:30'},{label:'U 20:06',bbox:[1,2,3,4]}]
  const decisions=[{input_index:1,action:'confirmed'},
    {input_index:2,action:'unresolved',priority:'medium',date_method:'missing_day'}]
  const selection={gap_ids:['selected'],unrecovered:[{input_index:2,reason:'missing_day',priority:'critical'}],
    page_issues:{extraction_error:1,review_pending:1},page_priorities:{extraction_error:'critical',review_pending:'high'}}
  const groups=classify(items,observations,decisions,selection)
  const scoped=scopedGroups(groups,'delivery',selection)
  const visible=Object.values(scoped).flat()
  assert.deepEqual(visible.map(i=>i.id),['selected','decision-1','delivery-page-extraction_error','delivery-page-review_pending'])
  assert.deepEqual(visible[1].bbox,[1,2,3,4])
  assert.equal(visible[1].decision.reason,'missing_day')
  assert.equal(visible[2].bbox,undefined)
  assert.equal(scopedGroups(groups,'open',selection).critical.length,4)
  assert.equal(groups.critical.find(i=>i.id==='decision-1').category,'critical')
  assert.equal(scoped.high[0].category,'high')
  assert.equal(scopedGroups(groups,'resolved',selection,observations,decisions).resolved.length,1)
  assert.equal(scopedGroups(groups,'all',selection,observations,decisions),groups)
  assert.equal(itemReference({scope:'L'},{row:{key:'d',page:1,ref:'p'}},'effective',visible[1]).reason,'missing_day')
  assert.equal(itemReference({scope:'L'},{row:{key:'d',page:1,ref:'p'}},'effective',visible[2]).gap_id,undefined)
})


test('checkboxes separate unchanged, manually changed and AI changed punches',async()=>{
  const {classify,filteredGroups,filterCounts,toggleGroup,eventLevels,defaults}=await import('../src/explorer-priorities.js')
  const event=(id,origin,attribute_provenance={})=>({id,kind:'semantic_event',origin,detail:{attribute_provenance}})
  const groups=classify([event('p','parser'),event('a','parser',{date:{origin:'ai_integration'}}),
    event('m','parser',{time:{origin:'manual_integration'}}),event('mix','ai_integration',{date:{origin:'manual_integration'}}),
    {kind:'semantic_gap',id:'g',priority:'critical',gap_status:'OPEN'}],[],[])
  assert.deepEqual(filterCounts(groups),{parser:1,manual:2,ai:1,critical:1,high:0,medium:0,low:0,info:0,resolved:0})
  assert.deepEqual(filteredGroups(groups,{...defaults,parser:false,manual:true,ai:true}).events.map(i=>i.id),['a','m','mix'])
  assert.equal(filteredGroups(groups,toggleGroup(defaults,eventLevels,false)).events.length,0)
  assert.equal(filteredGroups(groups,{...defaults,critical:false}).critical.length,0)
})


test('delivery preset selects only populated delivery levels and hides punches',async()=>{
  const {classify,deliveryPreset,filteredGroups}=await import('../src/explorer-priorities.js')
  const selection={gap_ids:['g'],unrecovered:[],page_issues:{review_pending:1},
    page_priorities:{review_pending:'high'}}
  const groups=classify([{kind:'semantic_gap',id:'g',priority:'critical',gap_status:'OPEN'},
    {kind:'semantic_gap',id:'extra',priority:'high',gap_status:'OPEN'},
    {kind:'semantic_event',id:'e',origin:'parser'}],[],[],selection)
  const preset=deliveryPreset(groups,selection)
  assert.equal(preset.filters.parser,false)
  assert.equal(preset.filters.critical,true)
  assert.equal(preset.filters.high,true)
  assert.equal(preset.filters.medium,false)
  assert.deepEqual(Object.values(filteredGroups(preset.available,preset.filters)).flat().map(i=>i.id),
    ['g','delivery-page-review_pending'])
  assert.deepEqual(Object.values(filteredGroups(groups,{...preset.filters,parser:true})).flat().map(i=>i.id),
    ['g','extra','delivery-page-review_pending','e'])
})
