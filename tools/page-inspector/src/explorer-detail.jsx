import React, { useEffect, useState } from 'react'
import * as pdfjs from 'pdfjs-dist'
import worker from 'pdfjs-dist/build/pdf.worker.min.mjs?url'
import { PdfCanvas, Reconstruction } from './document-canvas'
import { apiUrl } from './inspector-cache'
import { copyText } from './inspector-shared'
import { link } from './explorer-route'
import { itemReference,itemLink,findFocusedItem,withoutItemFocus } from './explorer-reference'
import { ItemContextMenu } from './explorer-context-menu'
import { Button, Switcher } from './explorer-ui'
import { viewItems } from './explorer-layers'
import { ManualPeriod } from './explorer-manual-period'
import { Panel } from './explorer-panel'
import { classify, defaults, filteredGroups, scopedGroups, deliveryPreset } from './explorer-priorities'

pdfjs.GlobalWorkerOptions.workerSrc = worker

function Document({r,data,mode,selected,onSelect,onContextMenu,items}) {
  const [pdf,setPdf] = useState(null)
  const [failed,setFailed] = useState(false)
  const [zoom,setZoom] = useState(100)
  const [reconstruction,setReconstruction] = useState(false)
  useEffect(()=>{
    setPdf(null); setFailed(false)
    const task = pdfjs.getDocument(apiUrl('pdf',{lot:r.lot,doc:r.doc}))
    let live = true
    task.promise.then(value=>{if(live)setPdf(value)},()=>{if(live)setFailed(true)})
    return ()=>{live=false; task.destroy()}
  },[r.lot,r.doc])
  const layer=data.semantic[mode==='ai'?'effective':mode]
  const showPdf=pdf && !reconstruction
  const aligned=layer?.layout_matches
  const props={data,onSelect,onContextMenu,selected,overlays:[...data.overlays,...(aligned?items||[]:[])],
    enabled:{semantic_event:true,semantic_date:true,semantic_gap:true,ai:true}}
  return <section data-document-scroll className="min-w-0 overflow-auto bg-slate-200/70 rounded-lg">
    <div className="sticky top-0 z-10 flex flex-wrap gap-2 items-center p-2 text-xs bg-white border-b border-slate-200">
      {failed?'PDF non disponibile · ricostruzione':!pdf?'Caricamento PDF…':<Button onClick={()=>setReconstruction(!reconstruction)}>{reconstruction?'Mostra PDF':'Ricostruzione'}</Button>}
      {mode==='ai' && <span>Posizioni AI non verificate{!aligned?' · overlay non disponibile':''}</span>}
      {showPdf&&!data.source_sha256 && <span>PDF senza impronta · overlay disattivato</span>}
      <Button aria-label="Riduci zoom" className="ml-auto"  onClick={()=>setZoom(Math.max(60,zoom-20))}>−</Button>{zoom}%<Button aria-label="Aumenta zoom" onClick={()=>setZoom(Math.min(300,zoom+20))}>+</Button>
    </div>
    <div className="p-3" style={{width:zoom+'%'}}>
      {showPdf?<PdfCanvas {...props} pdf={pdf} page={data.row.page} allowOverlay={!!data.source_sha256&&aligned}/>:<Reconstruction {...props}/>}
    </div>
  </section>
}

export function Detail({r,data,list,open,review,loading,refreshing,onSaved,onManualFilter}) {
  const [mode,setMode]=useState(r.stage)
  const [selected,select]=useState(null)
  const [copied,setCopied]=useState('')
  const [menu,setMenu]=useState(null)
  const [notice,setNotice]=useState('')
  const [visibility,setVisibility]=useState(()=>({filters:defaults,delivery:r.stage==='effective' && review && (!r.query.source || r.query.source==='review')}))
  const [saving,setSaving]=useState(false)
  const [periodBusy,setPeriodBusy]=useState(false)
  const [pendingChecked,setPendingChecked]=useState(null)
  const [reviewError,setReviewError]=useState('')
  const busy=saving || refreshing || periodBusy
  const writable=r.stage==='effective' && !data.historical && !data.pending_periods
  const checked=busy && pendingChecked!==null ? pendingChecked : !!data.row.manual_reviewed
  useEffect(()=>{select(null);setCopied('');setReviewError('');setPendingChecked(null);setMenu(null);setNotice('')},[data.row.ref,data.generation])
  async function toggleReview(checked) {
    if(busy || loading || !writable) return
    setPendingChecked(checked);setSaving(true); setReviewError('')
    try {
      const response=await fetch('/api/manual-gap-review',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot:r.lot,document_id:data.row.key,page_ref:data.row.ref,generation:data.generation,checked})})
      if(!response.ok) throw Error('HTTP '+response.status)
      onSaved()
    } catch(e) {setPendingChecked(null);setReviewError('Salvataggio non riuscito: '+e.message)}
    finally {setSaving(false)}
  }
  useEffect(()=>{
    const key=e=>{
      if(menu || loading || busy || e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey || e.shiftKey || e.repeat ||
          e.target?.closest?.('input, textarea, select, button, [contenteditable], [role="slider"], [role="combobox"]')) return
      const target=e.key==='ArrowLeft'?list.previous:e.key==='ArrowRight'?list.next:null
      if(target){e.preventDefault();history.pushState(null,'',open(target));window.dispatchEvent(new Event('popstate'))}
      if(e.key.toLowerCase()==='r' && writable){e.preventDefault();toggleReview(!checked)}
    }
    window.addEventListener('keydown',key)
    return ()=>window.removeEventListener('keydown',key)
  })
  const stage=mode==='parsed' ? 'parsed' : mode==='effective'?'effective':r.stage
  const items=viewItems(data,stage)
  const observations=viewItems(data,'ai')
  const selection=stage==='effective'?data.delivery_selection:null
  const allGroups=classify(items,observations,stage==='effective'?data.decisions:[],selection)
  const presetActive=mode==='effective' && !!selection && visibility.delivery
  const preset=presetActive?deliveryPreset(allGroups,selection):null
  const availableGroups=preset?.available||allGroups
  const filters=preset?.filters||visibility.filters
  const groups=filteredGroups(availableGroups,filters)
  const overlay=['parsed','effective'].includes(mode)?Object.values(groups).flat():[]
  const change=next=>{select(null);setMenu(null);setVisibility({filters:next||defaults,delivery:false})}
  const toggleDelivery=()=>{
    select(null);setMenu(null)
    setVisibility(old=>({...old,delivery:!presetActive}))
  }
  const choose=item=>{
    if(item.kind==='ai') {setMode('effective');setNotice('Osservazione AI originale; non necessariamente integrata.')}
    else {
      setMode(stage)
      if(item.category && (!filters[item.category] || (presetActive&&!Object.values(availableGroups).flat().some(i=>i.id===item.id&&i.kind===item.kind))))
        setVisibility({filters:{...filters,[item.category]:true},delivery:false})
    }
    select({...item})
  }
  useEffect(()=>{
    if(r.query.focusItem==null)return
    const base=classify(viewItems(data,r.stage),viewItems(data,'ai'),r.stage==='effective'?data.decisions:[],r.stage==='effective'?data.delivery_selection:null)
    const deliveryFocused=findFocusedItem(scopedGroups(base,'delivery',data.delivery_selection),r.query)
    const focused=deliveryFocused||findFocusedItem(base,r.query)
    if(focused){setVisibility(old=>({delivery:!!deliveryFocused,filters:{...old.filters,[focused.category]:true}}));setMode(r.stage);select({...focused})}
    else setNotice('Elemento non presente nella pubblicazione corrente.')
  },[r.query.focusItem,r.query.focusKind,r.stage,data.row.ref,data.generation])
  const onContextMenu=(e,item)=>{
    if(loading || !['semantic_gap','semantic_event','semantic_date'].includes(item.kind))return
    e.preventDefault();e.stopPropagation()
    setMenu({item,stage,x:e.clientX,y:e.clientY,trigger:e.currentTarget})
  }
  const copyItem=async(value)=>{
    try{await copyText(value);setNotice('Copiato negli appunti')}
    catch{setNotice('Copia non riuscita')}
  }
  const menuActions=menu ? [
    ['Copia riferimento',()=>copyItem(JSON.stringify(itemReference(r,data,menu.stage,menu.item),null,2))],
    ['Copia ID',()=>copyItem(String(menu.item.id))],
    ['Copia link diretto',()=>copyItem(new URL(itemLink(r,menu.stage,menu.item),location.origin).href)],
    ['Mostra nel documento',()=>choose(menu.item)],
    ['Copia dettagli JSON',()=>copyItem(JSON.stringify(menu.item.detail || menu.item.decision || menu.item,null,2))]
  ] : []
  const options=[['original','Originale'],['parsed','Estrazione Euristica'],['effective','Integrate']]
    .filter(([id])=>id==='original'||data.semantic[id])
  const {row}=data
  const coverage=data.semantic.effective?.event_coverage
  const action = (target,text)=>target && !busy?<Button asChild><a href={open(target)}>{text}</a></Button>:<Button disabled>{text}</Button>
  return <>
    <div className="flex items-center flex-wrap gap-2 mb-4">
      <Button asChild><a href={link(r.scope,r.stage,null,{...withoutItemFocus(r.query),from:null},review)}>← Elenco</a></Button>
      <h1 className="truncate max-w-sm font-semibold">{row.name} · p. {row.page}</h1>
      {r.stage==='effective' && <label className="flex items-center gap-2 rounded border border-emerald-200 bg-emerald-50 px-3 py-2 text-sm text-emerald-900"><input type="checkbox" className="size-4 accent-emerald-700" checked={checked} disabled={busy || loading || !writable} onChange={e=>toggleReview(e.target.checked)}/>Revisionata manualmente <kbd className="text-[10px] text-emerald-700">R</kbd>{busy && <span role="status" className="text-xs">Salvataggio…</span>} {row.manual_reviewed && '· '+row.manual_closed+' lacune chiuse'}{row.manual_reviewed && !!row.manual_remaining && ' · '+row.manual_remaining+' nuove da verificare'}</label>}
      {coverage && coverage.reviewed_pages>0 && <span className={'rounded px-2 py-1 text-xs '+(coverage.not_recovered?'bg-amber-100 text-amber-900':'bg-emerald-50 text-emerald-900')} title={JSON.stringify(coverage.not_recovered_reasons)}>AI: {coverage.represented}/{coverage.observed_ai} rappresentate · {coverage.not_recovered} non recuperate</span>}
      {notice && <span role="status" className="text-teal-800 text-xs">{notice}</span>}
      {reviewError && <span role="alert" className="text-red-700 text-sm">{reviewError}</span>}
      <div className="ml-auto flex flex-wrap gap-2">{action(list.previous,'← Precedente')}
        {action(list.next,'Successiva →')}
        <Button primary onClick={()=>copyText(location.href).then(()=>setCopied('Copiato'),()=>setCopied('Copia non riuscita'))}>{copied||'Copia link'}</Button>
      </div>
    </div>
    <div className="grid gap-3 lg:grid-cols-[200px_minmax(0,1fr)_300px] lg:h-[calc(100dvh-155px)]">
      <aside className="overflow-auto max-lg:max-h-44">
        <h2 className="font-semibold mb-3">{review?'Da revisionare':'Pagine'} · {list.position==null?'Fuori filtro':(list.position+1)+' / '+list.total}</h2>
        {r.stage==='effective' && <label className="block mb-3 text-xs text-slate-600">Revisione manuale<select className="block w-full mt-1 rounded border border-slate-200 bg-white p-2" disabled={busy || loading} value={r.query.manual || 'all'} onChange={e=>onManualFilter(e.target.value)}><option value="all">Tutte</option><option value="open">Da revisionare</option><option value="closed">Revisionate</option></select></label>}
        {list.rows.map(item=><a key={item.ref} ref={node=>{if(node && item.ref===row.ref)node.scrollIntoView({block:'nearest'})}} href={open(item)} aria-current={item.ref===row.ref?'page':undefined}
          className="block p-3 rounded-lg hover:bg-slate-100 aria-[current]:bg-teal-100 aria-[current]:text-teal-950">
          <div className="truncate text-xs" title={item.name}>{item.name}</div>
          <div className="font-medium">Pag. {item.page} · {item.events} eventi{item.manual_reviewed && <span className="block text-xs font-semibold text-emerald-700">✓ {item.manual_remaining?'Nuove lacune':'Revisionata manualmente'}</span>}</div></a>)}
      </aside>
      <div className="grid grid-rows-[auto_minmax(0,1fr)] gap-2 min-w-0 min-h-0 max-lg:h-[75vh]">
        <div className="flex flex-wrap gap-2 items-center">
          <Switcher value={mode} label="Livello" options={options} onChange={v=>{select(null);setMenu(null);setMode(v)}}/>
        </div>
        <Document key={r.lot+':'+r.doc} {...{r,data,mode,selected}} items={overlay} onSelect={select} onContextMenu={onContextMenu}/>
      </div>
      <Panel key={stage} {...{data,stage,mode,groups,availableGroups,items,observations,selected,choose,open,filters,change,onContextMenu,presetActive,toggleDelivery,canPreset:mode==='effective'&&!!selection}}
        periodControl={r.stage==='effective'&&<ManualPeriod key={data.row.ref} {...{data,r,onSaved}} disabled={loading||saving||refreshing} onBusy={setPeriodBusy}/>}/>
      {menu && <ItemContextMenu menu={menu} close={()=>setMenu(null)} actions={menuActions}/>}
    </div>
  </>
}
