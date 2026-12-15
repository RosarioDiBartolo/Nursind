import React from 'react'
import { Button } from './explorer-ui'
import { link } from './explorer-route'

const number = n => n==null ? '—' : n.toLocaleString('it-IT')
const hints = {
  high:['Carico elevato','bg-red-500','text-red-700'],
  remaining:['Da recuperare','bg-amber-500','text-amber-800'],
  clear:['Nessuna lacuna operativa','bg-emerald-500','text-emerald-700'],
  unknown:['Dati non disponibili','bg-slate-400','text-slate-500']
}
function Metrics({counts,summary=false}) {
  return <dl className="grid grid-cols-2 sm:grid-cols-4 gap-x-3 gap-y-3">
    {[['employees','Dipendenti'],['documents','Documenti'],['pages','Pagine'],['recovery_pages','Pagine da recuperare']].map(([key,label])=>
      <div key={key} className="min-w-0">
        <dt className="text-xs text-slate-500 leading-tight">{label}</dt>
        <dd className={(summary?'text-2xl':'text-xl')+' font-semibold tabular-nums tracking-tight '+(key==='recovery_pages'&&counts?.[key]>0?'text-amber-800':'text-slate-900')}>{number(counts?.[key])}</dd>
      </div>)}
  </dl>
}
function LotCard({lot}) {
  const [hint,dot,ink]=hints[lot.workload]
  const c=lot.counts
  const ratio=c?.pages && c.recovery_pages<=c.pages ? 100*c.recovery_pages/c.pages : null
  return <article className="rounded-xl border border-slate-200 bg-white p-4 space-y-3 shadow-xs">
    <div className="flex items-start justify-between gap-2">
      <a className="font-semibold text-teal-800 hover:underline break-words min-w-0" href={link(lot.scope)}>{lot.name} →</a>
      <span className={'text-[11px] flex items-center gap-1.5 shrink-0 '+ink}><span className={'size-2 rounded-full '+dot}/>{hint}</span>
    </div>
    <Metrics counts={c}/>
    <div className="flex items-center justify-between flex-wrap gap-2 text-xs">
      <div className="space-y-0.5 text-slate-500">
        {ratio!=null&&<p>{ratio.toLocaleString('it-IT',{maximumFractionDigits:1})}% rispetto alle pagine elaborate</p>}
        {c?.documents_without_page>0&&<p className="text-amber-800">{number(c.documents_without_page)} documenti con errori senza numero pagina</p>}
        {lot.status==='parsed_only'&&<p className="text-amber-800">Stima euristica · Effective non disponibile</p>}
        {lot.status==='pending_periods'&&<p className="text-amber-800">{number(lot.pending_periods)} periodi manuali in attesa di merge</p>}
      </div>
      {lot.stage&&<Button asChild className="text-xs"><a href={link(lot.scope,lot.stage,null,lot.stage==='effective'?{source:'review'}:{},true)}>
        {lot.stage==='effective'?'Da recuperare':'Revisiona estrazione'} →</a></Button>}
    </div>
  </article>
}
export function BlockOverview({data,block,refresh,refreshing}) {
  const partial=data.known_lots<data.lot_count
  return <section className="space-y-5">
    <header className="flex items-center justify-between gap-3 flex-wrap">
      <div><h1 className="text-2xl font-semibold tracking-tight">{block}</h1>
        <p className="text-xs text-slate-500 mt-1">{number(data.lot_count)} lotti · ordinati per pagine da recuperare</p></div>
      <Button onClick={refresh} disabled={refreshing}>{refreshing?'Aggiornamento…':'↻ Aggiorna'}</Button>
    </header>
    <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">
      {data.lots.map(lot=><LotCard key={lot.scope} lot={lot}/>)}
    </div>
    <section className="rounded-xl bg-white border border-slate-200 p-5 space-y-4">
      <div className="flex flex-wrap items-baseline justify-between gap-2"><h2 className="text-lg font-semibold">Riepilogo del blocco{partial?' · parziale':''}</h2>
        <span className="text-xs text-slate-500">{number(data.known_lots)}/{number(data.lot_count)} lotti disponibili · {number(data.remaining_lots)} da recuperare</span></div>
      <Metrics counts={data.totals} summary/>
      {!!data.totals?.documents_without_page&&<p className="text-xs text-amber-800">{number(data.totals.documents_without_page)} documenti con errori senza numero pagina, separati dal conteggio delle pagine.</p>}
      {!!data.estimated_lots&&<p className="text-xs text-amber-800">{data.estimated_lots} lotti con stima da Parsed; i totali comprendono queste stime.</p>}
      {!!data.pending_lots&&<p className="text-xs text-amber-800">{data.pending_lots} lotti con periodi manuali in attesa di merge; i conteggi sono quelli dell'ultima pubblicazione.</p>}
      <p className="text-xs text-slate-500">Conteggi dai riepiloghi dei lotti: dipendenti, documenti e pagine presenti negli artefatti. I dipendenti sono distinti per lotto. Le pagine da recuperare seguono la selezione delle lacune della consegna. Carico elevato: almeno 100 pagine oppure almeno il 10% delle pagine elaborate.</p>
    </section>
  </section>
}
