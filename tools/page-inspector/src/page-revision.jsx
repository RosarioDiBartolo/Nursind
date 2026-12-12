import React, { useState } from 'react';
import {ObservationReview} from './observation-review.jsx';
export const pageState = row => row?.effective_state || row?.quality_state || row?.decision || 'NOT_PROCESSED';
export const pageLabel = row => pageState(row) + (row?.state_origin === 'manual_override' ? ' · Manuale' : row?.state_origin === 'integration_computed' ? ' · Integrazioni' : '') + (row?.state_conflict ? ' · Conflitto' : '');
export const originLabel = origin => ({parser:'Parser', ai_integration:'AI', manual_integration:'Manuale',
  manual_override:'Sovrascrittura manuale', integration_computed:'Calcolato dopo integrazioni',
  ocr:'OCR (metodo pagina)', pdf_native:'PDF nativo (metodo pagina)', unknown:'Fonte non documentata',
  gap:'Lacuna', layout:'Layout (origine non specificata)'})[origin] || origin || 'Non documentata';
const STATES = ['COMPLETE','PARTIAL','AMBIGUOUS','UNRECOGNIZED','UNSUPPORTED','EMPTY_VALID','NON_ATTENDANCE'];

export function PageRevision({data, lot, onSaved}) {
  const semantic = data?.semantic, parsed = semantic?.parsed?.quality;
  const effective = (semantic?.preview || semantic?.effective)?.quality;
  const quality = effective || parsed;
  const [value,setValue] = useState('');
  const [reason,setReason] = useState('');
  const [message,setMessage] = useState('');
  const [busy,setBusy] = useState(false);
  if (!parsed || !semantic.review_revision) return <small>Revisione disponibile dopo Parse Documents.</small>;
  const selected = value || (STATES.includes(quality.effective_state) ? quality.effective_state : 'PARTIAL');
  const history = effective?.state_history || [];
  const latest = history[history.length - 1];
  async function save(reset) {
    setBusy(true); setMessage('');
    try {
      const response = await fetch('/api/page-revisions', {method:'POST',
        headers:{'Content-Type':'application/json'},
        body: JSON.stringify({lot, document_id:data.diagnostic.source_doc_json,
          page_ref:data.diagnostic.page_ref, expected_revision:semantic.review_revision,
          expected_history:semantic.history_revision, value:reset ? null : selected, reason, reset})});
      if (!response.ok) throw Error(response.status === 503 ? 'Scrittura in corso: riprovare.' : 'Revisione rifiutata. Aggiornare Inspector e verificare la pagina.');
      const result = await response.json();
      setReason(''); setValue('');
      setMessage(result.published ? 'Revisione pubblicata.' : 'Revisione salvata, Merge Integrations necessario.');
      onSaved?.();
    } catch (error) {setMessage(error.message)}
    finally {setBusy(false)}
  }
  async function publish() {
    setBusy(true);setMessage('Aggiornamento dei risultati del lotto in corso…');
    try {
      const response=await fetch('/api/merge',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({lot})});
      if(!response.ok)throw Error('Aggiornamento non completato. Le modifiche salvate restano nello storico.');
      setMessage('Risultati del lotto aggiornati.');onSaved?.();
    } catch(error){setMessage(error.message)} finally{setBusy(false)}
  }
  return <section className="page-revision">
    <strong>{quality.effective_state} {quality.state_origin === 'manual_override' && <span className="manual-badge">✎ Manuale</span>}</strong>
    <small>Originale parser: {parsed.parser_state}</small>
    <small>Dopo integrazioni: {effective?.computed_state || 'Non pubblicato'}</small>
    <small>Fonte stato: {originLabel(quality.state_origin)}</small>
    {quality.state_conflict && <small role="alert">Revisione incompatibile con gli artefatti correnti.</small>}
    {semantic.status === 'merge_required' && <><small>Anteprima della pagina. Le modifiche salvate non sono ancora applicate ai risultati del lotto.</small>
      <button disabled={busy} onClick={publish}>Aggiorna risultati del lotto</button></>}
    <label>Modifica stato <select value={selected} onChange={e=>setValue(e.target.value)} disabled={busy}>{STATES.map(s=><option key={s}>{s}</option>)}</select></label>
    <label>Motivazione <textarea rows={2} maxLength={4000} value={reason} onChange={e=>setReason(e.target.value)} disabled={busy}/></label>
    <button disabled={busy||!reason.trim()} onClick={()=>save(false)}>Salva stato manuale</button>
    {latest?.operation === 'SET_PAGE_STATE' && <button disabled={busy||!reason.trim()} onClick={()=>save(true)}>Ripristina stato automatico</button>}
    {message && <small role="status">{message}</small>}
    <ObservationReview {...{data,lot,onSaved}}/>
    {!!history.length && <details><summary>Cronologia ({history.length})</summary>{history.map(h=><div key={h.revision_id}><b>{h.value || 'Ripristino automatico'} · {h.status}</b><small>{h.accepted_at} · {originLabel(h.source_origin)}</small><small>{h.reason}</small></div>)}</details>}
  </section>;
}
