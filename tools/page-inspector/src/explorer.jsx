import React, { useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { apiUrl } from './inspector-cache'
import { routeFor, link } from './explorer-route'
import { Button, Switcher, Issues, label } from './explorer-ui'
import { Detail } from './explorer-detail'
import './explorer.css'

function navigate(url) {
  history.pushState(null, '', url)
  window.dispatchEvent(new Event('popstate'))
}

function useData(url, revision=0) {
  const [result, set] = useState({})
  useEffect(() => {
    if (!url) return
    const controller = new AbortController()
    fetch(url, { signal:controller.signal, cache:'no-store' }).then(r => {
      const stale=r.headers.get('X-Published-Generation')
      if (r.status===409 && stale) throw Object.assign(Error('La generazione Effective pubblicata non è aggiornata. Serve un nuovo merge.'),{stale})
      if (!r.ok) throw Error(({409:'Generazione non disponibile o non aggiornata. Verifica il manifest e il merge.',
        503:'Pubblicazione in corso. Riprova tra poco.',404:'Risorsa non trovata.'})[r.status] || 'Errore HTTP ' + r.status)
      return r.json()
    }).then(data => {if (!controller.signal.aborted) set({url,data,revision})})
      .catch(e => {if (!controller.signal.aborted) set({url,error:e.message,stale:e.stale,revision})})
    return () => controller.abort()
  }, [url,revision])
  return result.url === url ? result : {}
}

function Pending({error,stale}) {
  const historical=new URL(location.href)
  if(stale) historical.searchParams.set('generation',stale)
  return <div role="status" className="p-8 text-center text-slate-600">{error || 'Caricamento…'}
    {stale && <Button asChild className="ml-3"><a href={historical.href}>Apri come storica</a></Button>}
    {error && <Button className="ml-3" onClick={()=>location.reload()}>Riprova</Button>}</div>
}

function Filters({r, kinds, source, update, lots}) {
  const q = r.query
  const review = r.view === 'to-review'
  return <form key={location.search} className="grid gap-3 p-4 text-xs text-slate-600 sm:grid-cols-3 xl:flex xl:items-end"
    onSubmit={e=>{e.preventDefault(); update({zero:null,...Object.fromEntries(new FormData(e.currentTarget)),offset:null})}}>
    <label className="flex-1">Lotto<select value={r.lot} onChange={e=>navigate(link(e.target.value.replace(/\/artifacts$/,''),r.stage,null,{},review))}>
      {lots.filter(l=>l.startsWith(r.block+'/')).map(l=><option key={l} value={l}>{l.replace(/\/artifacts$/,'').split('/').slice(1).join('/')}</option>)}</select></label>
    <label className="flex-1">Dipendente<input name="employee" defaultValue={q.employee} placeholder="Cerca…"/></label>
    <label className="flex-1">Documento<input name="name" defaultValue={q.name} placeholder="Nome file"/></label>
    {review && <><label className="flex-1">Provenienza<select value={source} onChange={e=>update({source:e.target.value,kind:null,offset:null})}>
      {r.stage==='effective' && <><option value="review">AI da verificare</option><option value="ai">AI incluse protette</option></>}
      <option value="gap">Gap aperti</option><option value="page">Stato pagina</option><option value="all">Tutte</option></select></label>
      <label className="flex-1">Problema<select name="kind" defaultValue={q.kind}><option value="">Tutti</option>{kinds.map(k=><option key={k} value={k}>{label(k)}</option>)}</select></label>
      <label className="xl:w-20">Min. problemi<input name="min" type="number" defaultValue={q.min} min="0" placeholder="1"/></label></>}
    <label className="flex items-center gap-2 h-9"><input className="size-4 accent-teal-700" type="checkbox" name="zero" value="1" defaultChecked={q.zero==='1'}/>Senza eventi</label>
    {r.stage==='effective' && <label className="flex-1">Revisione manuale<select name="manual" value={q.manual || 'all'} onChange={e=>update({manual:e.target.value,offset:null})}><option value="all">Tutte</option><option value="open">Da revisionare / nuove lacune</option><option value="closed">Revisionate manualmente</option></select></label>}
    <Button primary type="submit">Filtra</Button><Button type="button" onClick={()=>navigate(link(r.scope,r.stage,null,{generation:q.generation},review))}>Reset</Button>
  </form>
}

function Artifact({r,lots}) {
  const [revision, setRevision] = useState(0)
  const last = useRef(null)
  const detail = !!r.doc, q = r.query
  const review = r.view==='to-review' || (detail && q.from!=='pages')
  const source = q.source || (review && r.stage==='effective' ? 'review' : 'all')
  const base = {lot:r.lot,stage:r.stage, ...(q.generation && {generation:q.generation})}
  const params = Object.fromEntries(['name','employee','min','kind','zero','offset','manual'].filter(k=>q[k]).map(k=>[k,q[k]]))
  const list = useData(apiUrl('explorer',{...base,...params,source,view:review?'to-review':'pages',
    ...(detail && {focus:r.doc, number:r.number,limit:21})}), revision)
  const data = list.data
  const page = useData(detail && data ? apiUrl('explorer',{...base, generation:data.generation,doc:r.doc,page:r.number}) : null, revision)
  const open = row => link(r.scope,r.stage,row,{...q,from:review?'review':'pages'})
  const update = changes => navigate(link(r.scope,r.stage,null,{...q,...changes},review))
  const changeManual = manual => navigate(link(r.scope,r.stage,{doc:r.doc,page:r.number},{...q,manual,offset:null},review))
  if (detail && data && page.data) last.current={r,open,review,list:data,data:page.data}
  if (detail && last.current && !list.error && !page.error) {
    const loading = !data || !page.data
    const refreshing = list.revision!==revision || page.revision!==revision
    return <div className="relative" aria-busy={loading || refreshing}>
      <div inert={loading ? true : undefined}><Detail {...last.current} loading={loading} refreshing={refreshing}
        onSaved={()=>setRevision(n=>n+1)} onManualFilter={changeManual}/></div>
      {loading && <div className="absolute inset-0 z-30 bg-white/40 flex justify-center items-start pt-16 pointer-events-auto"><span role="status" className="rounded bg-white px-4 py-2 shadow text-sm">Caricamento pagina…</span></div>}
    </div>
  }
  if (!data) return <Pending error={list.error} stale={list.stale}/>
  if (detail) return <Pending error={page.error}/>
  return <>
    <div className="flex items-center justify-between flex-wrap gap-3 mb-5">
      <div><h1 className="text-2xl font-semibold tracking-tight">{review?'Da revisionare':'Pagine'} <span className="text-slate-400">{data.total}</span></h1>
        <a className="text-xs text-slate-500 hover:underline" title={data.generation} href={link(r.scope,r.stage,null,{...q,generation:q.generation?null:data.generation},review)}>
          {q.generation?'Generazione fissata · torna all’attiva':'Generazione attiva · fissa'} {data.generation.slice(0,12)}</a></div>
      <Switcher label="Vista" value={review?'review':'pages'} onChange={v=>navigate(link(r.scope,r.stage,null,{generation:q.generation},v==='review'))}
        options={[['pages','Tutte le pagine'],['review','Da revisionare']]}/>
    </div>
    <section className="rounded-xl border border-slate-200 bg-white shadow-xs overflow-hidden">
      <Filters {...{r,source,update,lots}} kinds={data.kinds}/>
      <div className="overflow-auto"><table className="text-left w-full whitespace-nowrap">
        <thead className="bg-slate-50 text-xs text-slate-500"><tr>{['Documento','Dipendente','Pagina','Eventi',review?'Problemi':'Stato',review?'Quantità':''].map(k=><th className="px-4 py-3 font-medium" key={k}>{k}</th>)}</tr></thead>
        <tbody>{data.rows.map(row=><tr key={row.ref} className="border-t border-slate-100 cursor-pointer hover:bg-teal-50/60 [&>td]:p-4"
          onClick={e=>{if (!e.target.closest('a')) navigate(open(row))}}>
          <td className="max-w-80 truncate font-medium text-teal-800"><a href={open(row)}>{row.name}</a></td><td>{row.employee}</td><td>{row.page}{row.manual_reviewed && <span className="ml-2 rounded bg-emerald-100 px-2 py-1 text-xs font-semibold text-emerald-800">✓ {row.manual_remaining?'Nuove lacune':'Revisionata'}</span>}</td><td>{row.events}</td>
          <td className="max-w-96">{review?<Issues items={row.issues}/>:row.state}</td><td>{review?row.count:'›'}</td>
        </tr>)}</tbody></table></div>
      {!data.rows.length && <p className="p-10 text-center text-slate-500">Nessuna pagina per questi filtri.</p>}
      <div className="flex items-center justify-end gap-3 p-4 border-t border-slate-100">
        {data.rows.length>0 && <span>{data.offset+1}–{data.offset+data.rows.length} di {data.total}</span>}
        <Button disabled={!data.offset} onClick={()=>update({offset:Math.max(0,data.offset-40)})}>Indietro</Button>
        <Button disabled={data.offset+40>=data.total} onClick={()=>update({offset:data.offset+40})}>Avanti</Button>
      </div>
    </section>
  </>
}

function Explorer() {
  const [,refresh] = useState(0)
  useEffect(()=>{
    const pop = ()=>refresh(n=>n+1)
    window.addEventListener('popstate',pop)
    return ()=>window.removeEventListener('popstate',pop)
  },[])
  const {data:lots,error} = useData('/api/lots')
  if (!lots) return <Pending error={error}/>
  let r
  try { r=routeFor(location.pathname,location.search,lots) } catch(e) {return <a href="/runs">{e.message} · Torna ai blocchi</a>}
  const children = r.lot ? ['parsed','effective'] : [...new Set(lots.map(l=>l.replace(/\/artifacts$/,'')).filter(l=>!r.block||l.startsWith(r.block+'/')).map(l=>r.block?l:l.split('/')[0]))]
  return <div onClick={e=>{
    const a=e.target.closest('a')
    if(a?.pathname.startsWith('/runs') && a.origin===location.origin && !e.ctrlKey && !e.metaKey && !e.shiftKey && !e.altKey && !e.defaultPrevented){
      e.preventDefault(); navigate(a.href)
    }
  }}>
    <header className="bg-white border-b border-slate-200 px-6 py-4 flex flex-wrap items-center gap-3">
      <a href="/runs" className="font-bold text-base text-teal-800">Nursind <span className="font-normal text-slate-500">Explorer</span></a>
      {r.block && <a href={link(r.block)}> / {r.block}</a>}
      {r.lot && <a href={link(r.scope)}> / {r.scope.split('/').slice(1).join('/')}</a>}
      {r.stage && <a href={link(r.scope,r.stage,null,{generation:r.query.generation})}> / {r.stage}</a>}

    </header>
    <main className="p-4 md:p-6 max-w-[1900px] mx-auto">
      {r.stage?<Artifact key={r.lot+':'+r.stage} {...{r,lots}}/>:<><h1 className="text-2xl font-semibold mb-5">{r.lot?'Artifact':r.block?'Lotti':'Blocchi'}</h1>
        <div className="grid gap-3 md:grid-cols-2 lg:grid-cols-3">{children.map(c=><div key={c} className="flex items-center justify-between gap-2 p-5 rounded-xl border border-slate-200 bg-white hover:border-teal-600">
          <a className="flex-1 font-medium break-all" href={r.lot?link(r.scope,c):link(c)}>{r.block&&!r.lot?c.slice(r.block.length+1):c} →</a>
          {r.lot && <Button asChild primary><a href={link(r.scope,c,null,{},true)}>Da revisionare</a></Button>}
          {r.lot && c==='effective' && <Button asChild><a href={link(r.scope,c,null,{source:'gap',manual:'open'},true)}>Revisiona lacune</a></Button>}</div>)}</div></>}
    </main>
  </div>
}
createRoot(document.getElementById('root')).render(<Explorer/>)
