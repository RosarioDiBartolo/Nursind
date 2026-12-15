import React, { useEffect, useState } from 'react'
import * as pdfjs from 'pdfjs-dist'
import worker from 'pdfjs-dist/build/pdf.worker.min.mjs?url'
import { PdfCanvas, Reconstruction } from './document-canvas'
import { apiUrl } from './inspector-cache'
import { copyText } from './inspector-shared'
import { link } from './explorer-route'
import { Button, Switcher } from './explorer-ui'
import { viewItems } from './explorer-layers'
import { LayerControls, Panel } from './explorer-panel'
import { classify, defaults, visibleItems } from './explorer-priorities'

pdfjs.GlobalWorkerOptions.workerSrc = worker

function Document({r,data,mode,selected,onSelect,items,filters,change}) {
  const [pdf,setPdf] = useState(null)
  const [failed,setFailed] = useState(false)
  const [zoom,setZoom] = useState(100)
  const [reconstruction,setReconstruction] = useState(false)
  useEffect(()=>{
    const task = pdfjs.getDocument(apiUrl('pdf',{lot:r.lot,doc:r.doc}))
    let live = true
    task.promise.then(value=>{if(live)setPdf(value)},()=>{if(live)setFailed(true)})
    return ()=>{live=false; task.destroy()}
  },[r.lot,r.doc])
  const layer=data.semantic[mode==='ai'?'effective':mode]
  const showPdf=pdf && !reconstruction
  const aligned=layer?.layout_matches
  const props={data,onSelect,selected,overlays:[...data.overlays,...(aligned?items||[]:[])],
    enabled:{semantic_event:true,semantic_date:true,semantic_gap:true,ai:true}}
  return <section data-document-scroll className="min-w-0 overflow-auto bg-slate-200/70 rounded-lg">
    <div className="sticky top-0 z-10 flex flex-wrap gap-2 items-center p-2 text-xs bg-white border-b border-slate-200">
      {failed?'PDF non disponibile · ricostruzione':!pdf?'Caricamento PDF…':<Button onClick={()=>setReconstruction(!reconstruction)}>{reconstruction?'Mostra PDF':'Ricostruzione'}</Button>}
      {mode==='ai' && <span>Posizioni AI non verificate{!aligned?' · overlay non disponibile':''}</span>}
      {showPdf&&!data.source_sha256 && <span>PDF senza impronta · overlay disattivato</span>}
      {['parsed','effective'].includes(mode) && <LayerControls {...{filters,change}}/>}
      <Button aria-label="Riduci zoom" className="ml-auto"  onClick={()=>setZoom(Math.max(60,zoom-20))}>−</Button>{zoom}%<Button aria-label="Aumenta zoom" onClick={()=>setZoom(Math.min(300,zoom+20))}>+</Button>
    </div>
    <div className="p-3" style={{width:zoom+'%'}}>
      {showPdf?<PdfCanvas {...props} pdf={pdf} page={data.row.page} allowOverlay={!!data.source_sha256&&aligned}/>:<Reconstruction {...props}/>}
    </div>
  </section>
}

export function Detail({r,data,list,open,review}) {
  const [mode,setMode]=useState(r.stage)
  const [selected,select]=useState(null)
  const [copied,setCopied]=useState('')
  const [filters,setFilters]=useState(defaults)
  const [saving,setSaving]=useState(false)
  const [reviewError,setReviewError]=useState('')
  async function toggleReview(checked) {
    setSaving(true); setReviewError('')
    try {
      const response=await fetch('/api/manual-gap-review',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot:r.lot,document_id:data.row.key,page_ref:data.row.ref,generation:data.generation,checked})})
      if(!response.ok) throw Error('HTTP '+response.status)
      location.reload()
    } catch(e) {setReviewError('Salvataggio non riuscito: '+e.message);setSaving(false)}
  }
  const change=next=>{select(null);setFilters(next || defaults)}
  const stage=mode==='parsed' ? 'parsed' : r.stage
  const items=viewItems(data,stage)
  const observations=viewItems(data,'ai')
  const groups=classify(items,observations,stage==='effective'?data.decisions:[])
  const overlay=['parsed','effective'].includes(mode) ? visibleItems(groups,filters) : viewItems(data,mode)
  const choose=item=>{
    if(item.kind==='ai') setMode('ai')
    else {
      setMode(stage)
      if(item.category && !filters[item.category]) setFilters({...filters,[item.category]:true})
    }
    select({...item})
  }
  const options=[['original','Originale'],['parsed','Parsed'],['effective','Effective'],['ai','Osservazioni AI']]
    .filter(([id])=>id==='original'||data.semantic[id])
  const {row}=data
  const action = (target,text)=>target?<Button asChild><a href={open(target)}>{text}</a></Button>:<Button disabled>{text}</Button>
  return <>
    <div className="flex items-center flex-wrap gap-2 mb-4">
      <Button asChild><a href={link(r.scope,r.stage,null,{...r.query,from:null},review)}>← Elenco</a></Button>
      <h1 className="truncate max-w-sm font-semibold">{row.name} · p. {row.page}</h1>
      {r.stage==='effective' && <label className="flex items-center gap-2 rounded border border-emerald-200 bg-emerald-50 px-3 py-2 text-sm text-emerald-900"><input type="checkbox" className="size-4 accent-emerald-700" checked={!!row.manual_reviewed} disabled={saving || data.historical || !!r.query.generation} onChange={e=>toggleReview(e.target.checked)}/>Revisionata manualmente {row.manual_reviewed && '· '+row.manual_closed+' lacune chiuse'}{row.manual_reviewed && !!row.manual_remaining && ' · '+row.manual_remaining+' nuove da verificare'}</label>}
      {reviewError && <span role="alert" className="text-red-700 text-sm">{reviewError}</span>}
      <div className="ml-auto flex flex-wrap gap-2">{action(list.previous,review?'Problema precedente':'Precedente')}
        {action(list.next,review?'Problema successivo':'Successiva')}
        <Button primary onClick={()=>copyText(location.href).then(()=>setCopied('Copiato'),()=>setCopied('Copia non riuscita'))}>{copied||'Copia link'}</Button>
      </div>
    </div>
    <div className="grid gap-3 lg:grid-cols-[200px_minmax(0,1fr)_300px] lg:h-[calc(100dvh-155px)]">
      <aside className="overflow-auto max-lg:max-h-44">
        <h2 className="font-semibold mb-3">{review?'Da revisionare':'Pagine'} · {list.position==null?'Fuori filtro':(list.position+1)+' / '+list.total}</h2>
        {list.rows.map(item=><a key={item.ref} ref={node=>{if(node && item.ref===row.ref)node.scrollIntoView({block:'nearest'})}} href={open(item)} aria-current={item.ref===row.ref?'page':undefined}
          className="block p-3 rounded-lg hover:bg-slate-100 aria-[current]:bg-teal-100 aria-[current]:text-teal-950">
          <div className="truncate text-xs" title={item.name}>{item.name}</div>
          <div className="font-medium">Pag. {item.page} · {item.events} eventi{item.manual_reviewed && <span className="block text-xs font-semibold text-emerald-700">✓ {item.manual_remaining?'Nuove lacune':'Revisionata manualmente'}</span>}</div></a>)}
      </aside>
      <div className="grid grid-rows-[auto_minmax(0,1fr)] gap-2 min-w-0 min-h-0 max-lg:h-[75vh]">
        <Switcher value={mode} label="Livello" options={options} onChange={v=>{select(null);setMode(v)}}/>
        <Document {...{r,data,mode,selected,filters,change}} items={overlay} onSelect={select}/>
      </div>
      <Panel key={stage} {...{data,stage,mode,groups,items,observations,selected,choose,open,filters}}/>
    </div>
  </>
}
