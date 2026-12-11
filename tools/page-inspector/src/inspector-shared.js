export const layers = {words:['Parole','#64748b'], lines:['Righe','#2563eb'],
  tables:['Tabelle acquisite','#9333ea'], cells:['Celle acquisite','#0891b2'],
  inferred_tables:['Tabelle stimate','#7c3aed'], inferred_cells:['Celle stimate','#0d9488'],
  page_date:['Data pagina','#9333ea'], row_dates:['Date giornaliere','#0891b2'],
  events:['Eventi CSV','#16a34a'], trace:['Trace parser','#0284c7'],
  labels:['Label e righe candidate','#db2777'], columns:['Intestazioni colonne','#ea580c'], candidates:['Evidenze irrisolte','#dc2626'],
  ambiguities:['Ambiguità orarie','#f59e0b'], unmatched_rows:['Righe non riconosciute','#c2410c'], unsupported_events:['Eventi non validati','#a21caf']};
const url = (endpoint, params={}) => '/api/'+endpoint+'?'+new URLSearchParams(params);
async function get(endpoint, params) {
  const response = await fetch(url(endpoint, params), {cache:'no-store'});
  if (!response.ok) {
    const error=Error(endpoint+': '+response.status);
    error.status=response.status;
    throw error;
  }
  return response.json();
}
export const state = row => row.effective_state || row.quality_state || row.decision || 'NOT_PROCESSED';
export const review = row => row.review_required == null
  ? row.decision !== 'parsed' : String(row.review_required).toLowerCase() === 'true';
// Overlay IDs are only local to a page. Scope selections to their source.
const selectionKey = (lot, doc, page, overlay) => JSON.stringify([lot,doc,page,overlay.kind,overlay.id]);
const reasonLabels = {unmatched_daily_rows:'Righe giornaliere non riconosciute', unsupported_output_event:'Evento senza riscontro indipendente (non necessariamente errato)', no_independent_punch_candidates:'Nessuna timbratura candidata rilevata dal validatore', missing_event_timestamp:'Data/ora evento mancante', unmatched_punch_candidates:'Timbrature candidate non riconciliate', uncertain_clock_signals:'Segnali orari incerti', insufficient_validation_evidence:'Evidenza insufficiente per confermare la pagina', conflicting_source_event:'Evidenze in conflitto', parser_disagreement:'Disaccordo tra motori'};
const reasonLabel = reason => reasonLabels[reason] || ({incompatible_source_anchor:'Segnale testuale senza ancoraggio compatibile alle parole',unrecognized_punch_lexeme:'Token orario non riconosciuto'})[reason] || reason;
const reasonsOf = row => (row.quality_reasons||'').split(';').map(s=>s.trim()).filter(Boolean);
const percent = value => value == null || value === '' || !Number.isFinite(Number(value)) ? '—' : (Number(value)*100).toFixed(1)+'%';
const versionLabel = s => ({mixed:'Versioni miste',current:'Aggiornato (codice)',obsolete:'Obsoleto',incomplete:'Incompleto',legacy:'Legacy',not_processed:'Non elaborato',publishing:'Pubblicazione in corso'})[s] || 'Non disponibile';
export function referenceFor(lot, doc, page, overlay, diagnostic, allOverlays=[]) {
  const d=overlay.detail||{};
  const lineId=d.source_line_id ?? d.line_id ?? null;
  const line=allOverlays.find(o=>o.kind==='lines'&&o.detail.line_id===lineId);
  const words=allOverlays.filter(o=>o.kind==='words'&&lineId&&o.detail.line_id===lineId);
  const box=line?.bbox||overlay.bbox;
  const alignedLeft=box?allOverlays.filter(o=>{
    if(o.kind!=='lines'||o.detail.line_id===lineId||!o.bbox||o.bbox[2]>box[0])return false;
    const b=o.bbox;
    const overlap=Math.min(box[3],b[3])-Math.max(box[1],b[1]);
    return overlap>=.6*Math.min(box[3]-box[1],b[3]-b[1]);
  }).map(o=>({line_id:o.detail.line_id,text:o.label,bbox:o.bbox})):[];
  return {
    lot,
    document_json: diagnostic.source_doc_json || lot+'/documents/docs/'+doc,
    document_id: doc,
    page_no: page,
    page_ref: diagnostic.page_ref || null,
    layer: overlay.kind,
    overlay_id: overlay.id,
    label: overlay.label,
    origin: overlay.origin,
    line_id: lineId,
    word_index: d.word_index ?? null,
    page_word_index: d.page_word_index ?? null,
    char_start: d.char_start ?? null,
    char_end: d.char_end ?? null,
    event_id: d.event_id ?? null,
    source_event_ref: d.source_event_ref ?? null,
    bbox: overlay.bbox ?? null,
    parser_id: d.parser_id ?? diagnostic.parser_id ?? null,
    parser_version: diagnostic.parser_version ?? null,
    parser_fingerprint: diagnostic.parser_fingerprint ?? null,
    parser_run_id: diagnostic.parser_run_id ?? null,
    page_context: {
      year: diagnostic.page_year ?? null,
      month: diagnostic.page_month ?? null,
      year_month_source: diagnostic.year_month_source ?? null,
      decision: diagnostic.decision ?? null,
      quality_reasons: diagnostic.quality_reasons ?? null
    },
    line_context: lineId?{
      text: line?.label ?? null,
      bbox: line?.bbox ?? null,
      words: words.map(o=>({word_index:o.detail.word_index,text:o.label,bbox:o.bbox})),
      aligned_left_lines: alignedLeft
    }:null,
    detail: d
  };
}
export async function copyText(text) {
  if (navigator.clipboard?.writeText) {
    try { await navigator.clipboard.writeText(text); return; } catch (_) {}
  }
  const input=document.createElement('textarea');
  input.value=text;
  input.style.position='fixed';input.style.opacity='0';
  document.body.appendChild(input);
  try {
    input.select();
    if(!document.execCommand('copy')) throw Error('Clipboard non disponibile');
  } finally { input.remove(); }
}
