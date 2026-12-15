import React from 'react'

const months=['Gennaio','Febbraio','Marzo','Aprile','Maggio','Giugno','Luglio','Agosto','Settembre','Ottobre','Novembre','Dicembre']
const origins={parser:'Euristica',manual_integration:'Manuale',ai_integration:'AI'}
export function monthLabel(value) {
  const match=/^(\d{4})-(0[1-9]|1[0-2])$/.exec(value||'')
  return match?months[Number(match[2])-1]+' '+match[1]:value
}
export function PagePeriod({calendar=[],stage}) {
  return <section className="rounded-md border border-slate-200 bg-slate-50 p-2 text-xs space-y-1">
    <div className="flex items-center justify-between gap-2"><strong>Periodo della pagina</strong>
      <span className="text-slate-500">{stage==='parsed'?'Estrazione euristica':'Integrate'}</span></div>
    {!calendar.length?<p className="font-medium text-amber-800">Mese e anno non determinati</p>:<>
      {calendar.length>1&&<p className="text-slate-500">Più periodi rilevati · nessun mese unico presunto</p>}
      {calendar.map(item=><div key={item.period}>
        <p className="font-semibold text-sm">{monthLabel(item.period)}</p>
        <p className="text-slate-500">{item.sources.map(s=>origins[s]||s).join(' · ')}{!item.explicit?' · dalle date disponibili':''}</p>
      </div>)}
    </>}
  </section>
}
