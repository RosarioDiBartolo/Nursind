import React from 'react'

export function PageComparison({comparison,delivery}) {
  if(!comparison&&!delivery) return null
  return <div className="space-y-2 rounded-md border border-slate-200 bg-white p-2 text-xs">
    {comparison && <div>
      <p className="font-semibold">Timbrature READY · pagina</p>
      <p>Estrazione euristica <strong>{comparison.parsed}</strong> → Integrate <strong>{comparison.effective}</strong></p>
      {!!(comparison.added||comparison.removed) && <p className="text-amber-800" role="status">
        Differenze: +{comparison.added} / −{comparison.removed} occorrenze (anche correzioni a parità di totale).
      </p>}
    </div>}
    {delivery && <div className="space-y-1">
      <p className="font-semibold">Consegne pubblicate · documento</p>
      <p>Attuale: {delivery.parsed??'—'} euristiche → {delivery.effective??'—'} integrate</p>
      {!delivery.deliveries.length && <p className="text-slate-500">Nessuna consegna associabile al file.</p>}
      {delivery.deliveries.map(d=><div key={d.delivery+'/'+d.group} className="rounded border border-slate-100 p-2">
        <p className="font-medium">{d.delivery} / {d.group}</p>
        {d.unavailable?<p>Confronto non disponibile.</p>:<>
          <p>Pubblicate: {d.parsed??'—'} → {d.effective??'—'}{d.filtered!=null?' · '+d.filtered+' filtrate':''}</p>
          <p>Pagina nelle lacune: {d.page_flagged==null?'non verificabile':d.page_flagged?'sì':'no'}
            {delivery.page_selected!=null?' · atteso: '+(delivery.page_selected?'sì':'no'):''}</p>
          {d.differences.length>0&&<p role="status" className="font-semibold text-amber-800">Discrepanza: {d.differences.map(k=>({parsed_count:'conteggio euristico',effective_count:'conteggio integrato',page_gap:'pagina nelle lacune'}[k])).join(', ')}</p>}
          <p className="text-slate-500">La copertura della consegna contiene totali per file, non le singole timbrature.</p>
        </>}
      </div>)}
    </div>}
  </div>
}
