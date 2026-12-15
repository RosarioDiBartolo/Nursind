import React from 'react'
import { AccordionSection } from './inspector-ui'
import { label } from './explorer-ui'
import { categories } from './explorer-priorities'
import { DisplayChecks } from './explorer-checkboxes'
import { PageComparison } from './explorer-comparison'
import { PagePeriod } from './explorer-page-period'

function Dot({name}) {
  return <span aria-hidden className="inline-block size-2 rounded-full shrink-0" style={{backgroundColor:categories[name][1]}}/>
}

const nameOf = item => item.kind==='semantic_event' ? (item.display_label||item.label) : item.deliveryReason ? (item.pageIssue?label(item.deliveryReason):'AI · '+item.label+' · '+label(item.deliveryReason)) : item.diagnostic_category ? item.priority_reason : item.decision ? 'AI · '+label(item.decision.action)+' · '+item.label :
  item.detail?.reason ? label(item.detail.reason) : item.label
const located = i=>!!(i?.bbox||i?.point||i?.boxes?.length)
function Row({item,choose,selected,onContextMenu}) {
  const active=selected?.id===item.id && selected.kind===item.kind
  return <button onClick={()=>choose(item)} onContextMenu={e=>onContextMenu(e,item)} aria-pressed={active}
    className="text-left text-xs p-2 rounded-md hover:bg-slate-50 aria-pressed:bg-teal-50 focus-visible:outline-teal-600">
    <span className="block font-medium">{nameOf(item)}</span>
    <span className="block text-slate-600 mt-1">{item.diagnostic_category ? label(item.detail?.reason) : label(item.decision?.reason)||item.priority_reason}</span>
    {!located(item) && <span className="text-slate-500">Senza posizione</span>}
  </button>
}

const diagnosticLabels = {
  complete:'Completa', partial:'Parziale', unknown:'Indeterminata', not_applicable:'Non applicabile',
  inferred:'Verso inferito', review:'Da verificare', unverified:'Ipotesi da verificare',
  no_alerts:'Nessun avviso', warnings:'Avvisi di posizione'
}

const reasons = {
  unknown_page_quality:'Motivo della revisione non specificato',
  absence_not_proven_for_all_daily_rows:'Assenza di timbrature da confermare su alcune righe',
  uncertain_clock_signals:'Orari incerti', unmatched_daily_rows:'Righe giornaliere da associare',
  unmatched_punch_candidates:'Possibili timbrature da associare',
  conflicting_source_event:'Timbrature discordanti alla fonte', parser_disagreement:'Discordanza tra parser',
  error_missing_year_month:'Anno o mese mancante', error_day_weekday_mismatch:'Data e giorno della settimana discordanti',
  error_unresolved_movements:'Movimenti da verificare'
}

function DiagnosticSummary({summary}) {
  if(!summary) return null
  return <div className="space-y-1 rounded-md bg-slate-50 p-2">
    <dl className="grid grid-cols-2 gap-1">
      <dt>Estrazione</dt><dd>{diagnosticLabels[summary.extraction]}</dd>
      <dt>Affidabilità</dt><dd>{diagnosticLabels[summary.reliability]}</dd>
      <dt>Tracciabilità</dt><dd>{diagnosticLabels[summary.traceability]}</dd>
    </dl>
    {summary.inferred_events>0 && <p>Timbrature con verso inferito · {summary.inferred_events}</p>}
    {summary.categories.EXPECTED_EVENT>0 && <p>Posizioni E/U ipotetiche · {summary.categories.EXPECTED_EVENT}</p>}
    {summary.categories.MISSING_EVENT>0 && <p className="font-semibold text-red-800">Possibili timbrature mancanti · {summary.categories.MISSING_EVENT}</p>}
    {summary.residual_reasons.length>0 && <ul className="list-disc pl-4 text-slate-700">
      {summary.residual_reasons.map(r=><li key={r}>{reasons[r] || label(r)}</li>)}
    </ul>}
  </div>
}

export function Panel({data,stage,mode,groups,availableGroups,items,observations,selected,choose,open,filters,change,onContextMenu,presetActive,toggleDelivery,canPreset,periodControl}) {
  const {row,semantic,continuation:suggestion}=data
  const published=semantic[stage]
  const aiIssues=stage==='effective' ? data.decisions.filter(d=>d.priority).length : 0
  const original=semantic.parsed?.items.filter(i=>i.gap_status==='OPEN').length
  const pending=items.filter(i=>i.gap_status==='OPEN').length
  const manuallyClosed=items.filter(i=>i.gap_status==='MANUAL_CLOSED').length
  const state=published.quality?.effective_state || row.state
  const all=!presetActive
  const delivery=presetActive
  const selectedCount=['critical','high','medium','low','info','resolved'].flatMap(k=>groups[k]).reduce((n,i)=>n+(i.pageIssue?i.detail.count:1),0)
  return <aside className="overflow-auto rounded-lg bg-white border border-slate-200 p-4 space-y-4 break-words">
    <PagePeriod calendar={published.calendar} stage={stage}/>
    {periodControl}
    <PageComparison comparison={data.comparison} delivery={data.delivery_comparison}/>
    {mode!=='original' && <DisplayChecks groups={availableGroups} {...{filters,change,mode,presetActive,toggleDelivery,canPreset}}/>}
    {mode==='original' ? <p className="text-xs text-slate-500">Documento originale, senza sovrapposizioni.</p> : <>
    <div className="space-y-2 text-xs">
      <h2 className="text-sm font-semibold">{row.employee} · {state}</h2>
      {data.historical && <p className="text-amber-800">Stato cambiato durante la lettura · aggiorna la pagina</p>}
      {all && original!=null && stage==='effective' && <p>Gap originali Parsed · {original}</p>}
      {all && <DiagnosticSummary summary={published.diagnostics}/>}
      {delivery && <p className="font-semibold">Lacune della consegna · {selectedCount}</p>}
      {!all && !selectedCount && <p>Nessun elemento per questo filtro.</p>}
      {all && <p className="font-semibold">{stage==='parsed'?'Estrazione euristica':'Integrate'} · {pending} aperti · {items.filter(i=>['RESOLVED','COVERED'].includes(i.gap_status)).length} risolti{manuallyClosed>0 && ' · '+manuallyClosed+' chiusi manualmente'}</p>}
      {all && aiIssues>0 && <p>Le priorità includono anche {aiIssues} {aiIssues===1?'decisione AI da verificare':'decisioni AI da verificare'}.</p>}
      
      <p className="text-slate-500">Tratteggio · posizione non verificata o avviso grafico</p>
      {!published.layout_matches && <p className="text-amber-800">Layout diverso dalla pubblicazione. Overlay disattivato.</p>}
    </div>
    {selected && <div role="status" className="bg-teal-50 p-2 rounded-md text-xs">
      <strong>{nameOf(selected)}</strong> · {selected.diagnostic_category ? label(selected.detail.reason) : selected.priority_reason || selected.origin || 'Osservazione AI'}
      {!located(selected) && <p>Coordinate non disponibili.</p>}
    </div>}
    {all && stage==='effective' && suggestion && filters.medium && <div className="rounded-md bg-amber-50 p-3 text-xs space-y-1">
      <strong>Possibile continuazione · da verificare</strong>
      <p>{suggestion.date} · E {suggestion.entry} → U {suggestion.exit}</p>
      <p>Uscita senza data, non aggiunta.</p>
      <a className="underline" href={open({...row,page:suggestion.page})}>Controlla pagina {suggestion.page}</a>
    </div>}
    {['critical','high','medium','low','info'].filter(k=>groups[k].length).map(k=><AccordionSection key={k} defaultOpen={['critical','high','medium'].includes(k)}
      title={<span className="flex gap-2 items-center"><Dot name={k}/>{categories[k][0]} · {groups[k].reduce((n,i)=>n+(i.pageIssue?i.detail.count:1),0)}</span>}>
      {groups[k].map(i=><Row key={i.id} item={i} {...{choose,selected,onContextMenu}}/>)}
    </AccordionSection>)}
    {groups.events.length>0 && <AccordionSection title={'Timbrature · '+groups.events.length}>
      {groups.events.map(i=><button key={i.id} onClick={()=>choose(i)} onContextMenu={e=>onContextMenu(e,i)} className="flex gap-2 items-center text-left text-xs hover:underline">
        <Dot name={i.category}/>{i.display_label||i.label} · {categories[i.category][0]}{i.inferred_direction?' · verso inferito':''}{i.unverified?' · posizione non verificata':''}</button>)}
    </AccordionSection>}
    {all && stage==='effective' && <AccordionSection title={'Decisioni AI · '+data.decisions.length}>
      {data.decisions.map((d,i)=>{
        const o=observations[d.input_index-1]
        const target=Object.values(availableGroups).flat().find(item=>item.decision?.input_index===d.input_index || (d.entity_id && item.id===d.entity_id))
        return <button key={i} className="text-left text-xs hover:underline" disabled={!target} onClick={()=>choose(target)}>
          {label(d.action)} · {o?.label} {label(d.reason||d.association)}</button>
      })}
    </AccordionSection>}
    {groups.resolved.length>0 && <AccordionSection title={'Gap risolti · '+groups.resolved.length} defaultOpen={filters.resolved}>
      {groups.resolved.map(item=><Row key={item.id} {...{item,choose,selected,onContextMenu}}/>)}
    </AccordionSection>}
    </>}
  </aside>
}
