export const semanticLayers = {
  semantic_period:['Periodo','#9333ea'],semantic_daily_row:['Riga giornaliera','#db2777'],
  semantic_date:['Data','#0891b2'],semantic_event:['Timbratura','#16a34a'],
  semantic_table:['Tabella','#7c3aed'],semantic_column:['Colonna','#ea580c'],
  semantic_gap:['Lacuna','#dc2626']
};
export const semanticEnabled=Object.fromEntries(Object.keys(semanticLayers).map(k=>[k,true]));
export function semanticOverlays(data,mode,origin){
  if(mode==='evidence')return data?.overlays||[];
  const items=data?.semantic?.[mode]?.items||[];
  return [...(data?.overlays||[]).filter(o=>o.kind==='words' || (['lines','tables','cells'].includes(o.kind) && (origin==='all'||o.origin===origin))),
    ...items.filter(o=>origin==='all'||o.origin===origin||o.origin==='gap')];
}
export function pdfRotation(pg,data){return ((pg.rotate||0)-(data?.rotation_ccw||0)+360)%360}
export async function verifyLocalPdf(buffer,expected){
  if(!expected||!globalThis.crypto?.subtle)return false;
  const bytes=new Uint8Array(await crypto.subtle.digest('SHA-256',buffer));
  return Array.from(bytes,b=>b.toString(16).padStart(2,'0')).join('')===expected;
}
