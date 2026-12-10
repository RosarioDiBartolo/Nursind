// Shared local API. Annotation records never mutate parser artifacts.
export async function listAnnotations() {
  const response = await fetch('/api/annotations', {cache:'no-store'});
  if (!response.ok) throw Error('HTTP '+response.status);
  return response.json();
}
export async function saveAnnotation(note, reference, {idempotent=false}={}) {
  const response = await fetch('/api/annotations', {
    method:'POST', headers:{'Content-Type':'application/json'},
    body:JSON.stringify({note, reference, idempotent})
  });
  if (!response.ok) throw Error('HTTP '+response.status);
  return response.json();
}
// The previous Inspector stored page drafts under [lot, doc, page, revision].
// Keep the original revision, never claim a current parser fingerprint.
export function legacyReviewRecords(drafts) {
  const records = [];
  if (!drafts || typeof drafts !== 'object') return records;
  for (const [key, draft] of Object.entries(drafts)) {
    let source;
    try { source = JSON.parse(key); } catch { continue; }
    if (!Array.isArray(source) || source.length !== 4 || !draft || typeof draft !== 'object') continue;
    const [lot, document_id, page_no, revision] = source;
    if (typeof lot !== 'string' || !lot || typeof document_id !== 'string' || !document_id ||
        !Number.isInteger(page_no) || page_no < 1 || typeof revision !== 'string') continue;
    const status = typeof draft.status === 'string' ? draft.status : '';
    const note = typeof draft.note === 'string' ? draft.note.trim() : '';
    if (!note && !status) continue;
    records.push({note:note || 'Revisione pagina: '+status,
      reference:{lot,document_id,page_no,layer:'page',overlay_id:'page',
        review_revision:revision,review_status:status,origin:'legacy_local_review'}});
  }
  return records;
}
