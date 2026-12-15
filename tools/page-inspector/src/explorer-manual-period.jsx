import React, { useState } from 'react'
import { Button } from './explorer-ui'
import { monthLabel } from './explorer-page-period'

export function ManualPeriod({data,r,onSaved,disabled,onBusy}) {
  const status=data.manual_period
  const [period,setPeriod]=useState('')
  const [error,setError]=useState('')
  const [busy,setBusy]=useState(false)
  if(!status || data.historical) return null
  const pending=data.pending_periods||0
  async function request(route,body) {
    setBusy(true);onBusy(true);setError('')
    try {
      const response=await fetch(route,{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot:r.lot,...body})})
      if(!response.ok) throw Error('HTTP '+response.status)
      setPeriod('')
      onSaved()
    } catch(e) {setError('Operazione non riuscita: '+e.message+'. Aggiorna Explorer prima di riprovare.')}
    finally {setBusy(false);onBusy(false)}
  }
  const savedUnpublished=status.reason==='manual_period_already_entered' && !data.semantic.effective?.calendar?.some(i=>i.period===status.period && i.sources.includes('manual_integration'))
  if(!status.eligible && !savedUnpublished && !pending) return null
  return <section className="rounded-md border border-slate-200 p-2 space-y-2 text-xs">
    <strong>Integrazione manuale del periodo</strong>
    {status.eligible && <form className="space-y-2" onSubmit={e=>{
      e.preventDefault()
      if(!period || busy || disabled) return
      request('/api/manual-period',{document_id:data.row.key,page_ref:data.row.ref,
        generation:data.generation,period})
    }}>
      <p className="text-amber-800">Mese e anno mancanti{status.blocked_observations>0?' · '+status.blocked_observations+' osservazioni AI bloccate':''}.</p>
      <label className="block">Mese e anno verificati sul documento
        <input type="month" required value={period} disabled={disabled||busy}
          onChange={e=>setPeriod(e.target.value)} className="block w-full mt-1 rounded border border-slate-200 p-2"/>
      </label>
      <p className="text-slate-500">Solo per una pagina riferita a un unico mese. Non corregge date già note.</p>
      <Button primary type="submit" disabled={!period||disabled||busy}>Salva periodo</Button>
    </form>}
    {savedUnpublished && <p>{monthLabel(status.period)} · {status.pending?'salvato, da applicare':'registrato nello storico, non presente nella pubblicazione'}</p>}
    {!!pending && <div className="rounded bg-amber-50 p-2 space-y-2">
      <p>{pending} periodi salvati nel lotto, non ancora applicati. La vista mostra l'ultima generazione pubblicata.</p>
      <Button type="button" disabled={disabled||busy} onClick={()=>request('/api/merge',{})}>Applica periodi · Merge lotto</Button>
    </div>}
    {busy && <p role="status">Operazione in corso…</p>}
    {error && <p role="alert" className="text-red-700">{error}</p>}
  </section>
}
