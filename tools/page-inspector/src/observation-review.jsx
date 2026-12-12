import React, {useState} from 'react';

const labels={MATCHED:'Conferma un evento',MISSING:'Possibile evento mancante',DIFFERENT:'Possibile differenza',
  AMBIGUOUS:'Associazione ambigua',UNRESOLVED:'Da risolvere',STALE:'Evidenza da verificare',
  REVIEW_CONTEXT:'Contesto da verificare',REVIEW_COORDINATES:'Posizione PDF',POSSIBLE_CORRECTION:'Possibile differenza'};

function Reading({item, semantic, data, lot, onSaved, events}) {
  const candidates=item.reconciliation?.candidate_ids||[];
  const [target,setTarget]=useState(candidates.length===1 ? candidates[0] : '');
  const [time,setTime]=useState(item.time||'');
  const [direction,setDirection]=useState(item.direction||'');
  const [date,setDate]=useState(item.date||'');
  const [reason,setReason]=useState('');
  const [message,setMessage]=useState('');
  const [busy,setBusy]=useState(false);
  const kind=item.type||'event';
  async function save(action) {
    setBusy(true);setMessage('');
    const entity=events.find(e=>e.id===target);
    const changes={time};
    if(direction)changes.direction=direction;
    if(date)changes.date=date;
    if(!target && (item.point||item.bbox))changes.position={...(item.point?{point:item.point}:{}),...(item.bbox?{bbox:item.bbox}:{})};
    try {
      const response=await fetch('/api/entity-revisions',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot,request:{page_ref:data.diagnostic.page_ref,revision:semantic.review_revision,
          source_digest:semantic.review_source_digest,expected_history:semantic.history_revision,
          action:action|| (target?'UPDATE':'CREATE'),reason,observation_ids:[item.observation_id],
          ...(target?{target_id:target,expected_entity:entity?.entity_hash}:{}),
          ...((action||'')==='DELETE'?{}:{changes})}})});
      if(!response.ok)throw Error('Revisione rifiutata. Verifica lo stato della pagina e aggiorna Inspector.');
      const result=await response.json();
      setMessage(result.published?'Revisione pubblicata.':'Revisione salvata. Merge necessario.');
      onSaved?.();
    } catch(error){setMessage(error.message)} finally{setBusy(false)}
  }
  return <article className="observation-reading">
    <strong>{kind==='event'?`${item.direction||'?'} ${item.time}`:`${kind}: ${item.value||item.day||'Da risolvere'}`}</strong>
    <small>{item.date|| (item.day?`Giorno ${item.day}`:'Data non risolta')} ? {labels[item.reconciliation?.state]||item.reconciliation?.state||item.status}</small>
    <small>{item.source_origin==='ai_observation'?'AI':'Operatore'} ? {item.source?.model||item.model||'Modello non indicato'}</small>
    <small>{item.spatial_anchor?.boxes?.length||item.spatial_anchor?.point?'Posizione dichiarata, da verificare':'Posizione non disponibile'}</small>
    {item.evidence && <small>{item.evidence}</small>}
    {kind==='event' && <details><summary>Risolvi manualmente</summary>
      <label>Evento <select value={target} onChange={e=>setTarget(e.target.value)} disabled={busy}>
        <option value="">Nuova timbratura</option>{events.map(e=><option key={e.id} value={e.id}>{e.detail.value.event_kind||'?'} {e.detail.value.event_time_hhmm} ? {e.detail.value.date||e.detail.value.event_ts?.slice(0,10)||'Data sconosciuta'}</option>)}
      </select></label>
      <label>Orario <input value={time} onChange={e=>setTime(e.target.value)} placeholder="HH:MM" disabled={busy}/></label>
      <label>Direzione <select value={direction} onChange={e=>setDirection(e.target.value)} disabled={busy}>
        <option value="">{target?'Mantieni il valore corrente':'Non risolta'}</option><option>E</option><option>U</option></select></label>
      <label>Data <input type="date" value={date} onChange={e=>setDate(e.target.value)} disabled={busy}/></label>
      {target && <small>Lascia data e direzione vuote per conservare i valori correnti.</small>}
      <label>Motivazione <textarea value={reason} onChange={e=>setReason(e.target.value)} disabled={busy}/></label>
      <button disabled={busy||!reason.trim()||!/^([01]\d|2[0-3]):[0-5]\d$|^24:00$/.test(time)} onClick={()=>save()}>Salva revisione manuale</button>
      {target && <button disabled={busy||!reason.trim()} onClick={()=>save('DELETE')}>Escludi evento selezionato</button>}
      <small>La pagina deve essere aperta alla revisione. Gli attributi mancanti restano irrisolti.</small>
    </details>}
    {message && <small role="status">{message}</small>}
  </article>;
}

export function ObservationReview({data,lot,onSaved}) {
  const semantic=data?.semantic;
  const effective=semantic?.preview || semantic?.effective;
  const [reason,setReason]=useState('');
  const [message,setMessage]=useState('');
  const [busy,setBusy]=useState(false);
  if(!effective)return null;
  const events=(effective.items||[]).filter(e=>e.kind==='semantic_event'&&!e.detail.excluded);
  const observations=effective.observations||[];
  const reviews=effective.agent_reviews||[];
  const revisions=effective.entity_revisions||[];
  async function revoke(id){
    setBusy(true);setMessage('');
    try{
      const response=await fetch('/api/entity-revisions',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot,request:{page_ref:data.diagnostic.page_ref,revision:semantic.review_revision,
          source_digest:semantic.review_source_digest,expected_history:semantic.history_revision,
          action:'REVOKE',revokes:id,reason}})});
      if(!response.ok)throw Error('Revoca rifiutata. Aggiorna Inspector.');
      const result=await response.json();setMessage(result.published?'Revoca pubblicata.':'Revoca salvata. Merge necessario.');onSaved?.();
    }catch(error){setMessage(error.message)}finally{setBusy(false)}
  }
  return <>
    {!!reviews.length && <details><summary>Elaborazioni agenti ({reviews.length})</summary>{reviews.map(r=><div key={r.observation_id}>
      <b>{r.source?.model||'Agente'} ? {r.agent_status}</b><small>Osservazioni dichiarate: {r.observation_count} ? Stato di elaborazione indipendente dalla completezza della pagina.</small>
    </div>)}</details>}
    {!!observations.length && <details open><summary>Osservazioni ({observations.length}) ? applicazione esplicita</summary>
      {observations.map(item=><Reading key={item.observation_id} {...{item,semantic,data,lot,onSaved,events}}/>)}</details>}
    {!!revisions.length && <details><summary>Revisioni delle entit? ({revisions.length})</summary>
      <label>Motivazione della revoca <textarea value={reason} onChange={e=>setReason(e.target.value)}/></label>
      {revisions.map(r=><div key={r.revision_id}><b>{r.action} ? {r.status}</b><small>{r.reason}</small>
        {r.action!=='REVOKE'&&r.status!=='revoked'&&<button disabled={busy||!reason.trim()} onClick={()=>revoke(r.revision_id)}>Revoca revisione</button>}
      </div>)}{message&&<small role="status">{message}</small>}</details>}
    {events.some(e=>e.detail.attribute_provenance)&&<details><summary>Provenienza degli attributi</summary>{events.filter(e=>e.detail.attribute_provenance).map(e=><div key={e.id}>
      <b>{e.label}</b>{Object.entries(e.detail.attribute_provenance).map(([k,p])=><small key={k}>{k}: {p.origin} {p.reason&&`? ${p.reason}`}</small>)}</div>)}</details>}
  </>;
}
